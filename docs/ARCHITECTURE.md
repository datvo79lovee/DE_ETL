# Kiến trúc pipeline

Dữ liệu GitHub Archive được nạp theo giờ vào **MySQL, nguồn sự thật**. **Debezium** đọc binlog của MySQL để bắt mọi thay đổi (CDC) và đẩy vào **Kafka**. **Spark Structured Streaming** đồng bộ chúng sang MongoDB, Redis và lakehouse.

```mermaid
flowchart TB
    GH["GH Archive<br/>1 file JSON mỗi giờ"]

    subgraph A["A · Batch theo giờ"]
        SP["Spark batch job<br/>tham số --hour<br/>làm sạch, bỏ trùng theo id"]
    end

    subgraph SOT["MySQL · nguồn sự thật"]
        STG[("github_users_stg<br/>bảng staging")]
        TBL[("github_users, repos,<br/>orgs, events")]
        CTL[("etl_batch_control<br/>trạng thái từng lần chạy")]
        BIN[("binlog<br/>định dạng ROW")]
    end

    DBZ["C · Debezium<br/>chạy trong Kafka Connect,<br/>tự lưu offset"]
    KAF{{"Kafka · 1 broker<br/>topic theo bảng, key = id"}}
    SR["Schema Registry<br/>schema Avro, kiểm tra tương thích"]
    SS["D · Spark Structured Streaming<br/>checkpoint, foreachBatch"]

    MG[("MongoDB<br/>document theo id")]
    RD[("Redis<br/>trending, bộ đếm")]
    LK[("F · Lake: Iceberg trên MinIO<br/>bronze, silver, gold")]
    TR["Trino<br/>truy vấn OLAP"]
    AF["G · Airflow<br/>lịch chạy, backfill"]

    GH --> SP
    SP -->|"overwrite + truncate"| STG
    STG -->|"INSERT ... SELECT<br/>ON DUPLICATE KEY UPDATE"| TBL
    SP -.->|"RUNNING, SUCCESS, FAILED"| CTL
    TBL -->|"MySQL tự ghi<br/>mỗi thay đổi"| BIN
    BIN --> DBZ
    DBZ -->|"at-least-once"| KAF
    DBZ -.->|"đăng ký schema"| SR
    KAF --> SS
    SS -.->|"lấy schema theo ID"| SR
    SS -->|"upsert, xóa theo id"| MG
    SS -->|"ZADD, INCR"| RD
    SS -->|"append"| LK
    LK --> TR
    AF -.->|"spark-submit"| SP
    SP -.->|"tạm thời, bỏ ở giai đoạn D"| MG

    classDef done fill:#d3f9d8,stroke:#2b8a3e,color:#1b4332
    classDef wip fill:#fff3bf,stroke:#e67700,color:#5c3c00
    classDef todo fill:#f1f3f5,stroke:#868e96,color:#343a40,stroke-dasharray:4 3
    class GH,SP,MG,STG,KAF,CTL,DBZ,BIN,SS done
    class TBL,RD wip
    class SR,LK,TR,AF todo
```

Màu: xanh lá là đã chạy được, vàng là đang làm, xám nét đứt là kế hoạch.

## Các giai đoạn

| Giai đoạn | Nội dung | Trạng thái |
| --- | --- | --- |
| A | Spark nạp GH Archive theo giờ vào MySQL: staging + upsert, tham số `--hour`, bảng `etl_batch_control` | Xong cho `github_users`; repos, orgs, events chưa nạp |
| B | Trigger trên MySQL ghi thay đổi vào `change_log`, chỉ ghi khi giá trị thật sự đổi | Đã viết, không nằm trên đường chính; dùng ở giai đoạn H |
| C | Debezium đọc binlog và đẩy vào Kafka (1 broker, RF = 1, 3 partition). Bắt đầu với JSON, sau đó chuyển sang Avro + Schema Registry | JSON đã chạy cho `github_users`; Avro chưa làm |
| D | Spark Structured Streaming đọc event từ Kafka, upsert và xóa theo `id` trên MongoDB, cập nhật Redis | Đã chạy cho `github_users` (MongoDB và Redis); trending chưa làm |
| E | Script đối soát dữ liệu giữa MySQL, MongoDB và Redis | Kế hoạch (đã đối soát tay, mọi giá trị khớp) |
| F | Lakehouse: Iceberg trên MinIO, bronze/silver/gold, truy vấn bằng Trino | Kế hoạch |
| G | Docker Compose cho toàn bộ hệ thống, Airflow lập lịch job batch | Docker Compose đã xong, chạy được từ bản clone mới; Airflow chưa làm |
| H | So sánh CDC bằng trigger với Debezium trên một database riêng | Kế hoạch, sau khi pipeline chính hoàn thiện |

## Vì sao thiết kế như vậy

- **Một nguồn sự thật.** Chỉ MySQL được coi là đúng. MongoDB, Redis và lake đều dựng lại được từ MySQL hoặc bằng cách phát lại Kafka. Khi số liệu lệch, MySQL là bên phân xử.
- **Không ghi song song vào nhiều DB (dual write).** Nếu ghi MySQL thành công mà MongoDB lỗi, hai bên sẽ lệch nhau mà không ai biết. Vì vậy job batch chỉ ghi MySQL; các nơi khác nhận thay đổi qua Kafka.
- **Bảng staging trong MySQL.** Spark JDBC chỉ biết INSERT, và ghi theo từng partition nên có thể dừng giữa chừng. Spark ghi vào bảng nháp, rồi một câu SQL duy nhất gộp sang bảng thật trong một transaction, nên bảng thật không bao giờ ở trạng thái ghi dở.
- **Debezium đọc binlog thay vì dùng trigger.** Trigger bắt MySQL ghi thêm một dòng log trong mỗi transaction. Debezium đọc binlog mà MySQL vốn đã ghi, và tự lưu vị trí đã đọc, nên không cần viết producer riêng.
- **Schema Registry giữ hợp đồng dữ liệu giữa Debezium và consumer.** Mỗi message chỉ mang schema ID thay vì cả schema. Khi sửa schema, registry kiểm tra tương thích (mặc định `BACKWARD`), nên consumer cũ không bị vỡ.
- **Chạy lại không trùng (idempotent) ở mọi bước:**
    - Batch: upsert theo khóa chính.
    - Debezium: at-least-once, đọc tiếp từ offset đã lưu.
    - Bên nhận: upsert theo `id`, nên message trùng không tạo bản ghi trùng.

## Công nghệ

PySpark 3.5 · MySQL 8.0 · MongoDB (Mongo Spark Connector 10.5) · Redis · Debezium 3.7 · Kafka + Schema Registry (Avro) · Iceberg trên MinIO · Trino · Airflow · Docker
