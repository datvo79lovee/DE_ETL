# Kiến trúc pipeline

Dữ liệu GitHub Archive được nạp theo giờ vào **MySQL, nguồn sự thật**. Mọi thay đổi trong MySQL được bắt lại (CDC) và đi qua **Kafka**. **Spark Structured Streaming** đồng bộ chúng sang MongoDB, Redis và lakehouse.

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
        LOG[("change_log<br/>ghi bởi trigger")]
    end

    PROD["C · Producer Python<br/>đọc log theo seq,<br/>lưu watermark"]
    KAF{{"Kafka<br/>topic theo bảng, key = id"}}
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
    TBL -->|"B · trigger AFTER<br/>INSERT, UPDATE, DELETE"| LOG
    LOG --> PROD
    PROD -->|"at-least-once,<br/>Avro kèm schema ID"| KAF
    PROD -.->|"đăng ký schema"| SR
    KAF --> SS
    SS -.->|"lấy schema theo ID"| SR
    SS -->|"upsert theo id"| MG
    SS -->|"ZADD, INCR"| RD
    SS -->|"append"| LK
    LK --> TR
    AF -.->|"spark-submit"| SP
    SP -.->|"tạm thời, bỏ ở giai đoạn D"| MG

    classDef done fill:#d3f9d8,stroke:#2b8a3e,color:#1b4332
    classDef wip fill:#fff3bf,stroke:#e67700,color:#5c3c00
    classDef todo fill:#f1f3f5,stroke:#868e96,color:#343a40,stroke-dasharray:4 3
    class GH,SP,MG done
    class STG,TBL wip
    class CTL,LOG,PROD,KAF,SR,SS,RD,LK,TR,AF todo
```

Màu: xanh lá là đã chạy được, vàng là đang làm, xám nét đứt là kế hoạch.

## Các giai đoạn

| Giai đoạn | Nội dung | Trạng thái |
| --- | --- | --- |
| A | Spark nạp GH Archive theo giờ vào MySQL: staging + upsert, tham số `--hour`, bảng `etl_batch_control` | Đang làm (bảng `github_users`) |
| B | Trigger trên MySQL ghi thay đổi vào `change_log`, chỉ ghi khi giá trị thật sự đổi | Kế hoạch |
| C | Producer Python đọc `change_log` theo `seq`, đăng ký schema Avro với Schema Registry, gửi Kafka, lưu watermark | Kế hoạch |
| D | Spark Structured Streaming đọc Kafka, lấy schema theo ID từ Schema Registry, upsert sang MongoDB, cập nhật Redis | Kế hoạch (upsert Mongo theo `id` đã có) |
| E | Script đối soát số dòng giữa MySQL, Kafka và MongoDB | Kế hoạch |
| F | Lakehouse: Iceberg trên MinIO, bronze/silver/gold, truy vấn bằng Trino | Kế hoạch |
| G | Docker Compose cho toàn bộ hệ thống, Airflow lập lịch job batch | Kế hoạch |

## Vì sao thiết kế như vậy

- **Một nguồn sự thật.** Chỉ MySQL được coi là đúng. MongoDB, Redis và lake đều dựng lại được từ MySQL hoặc bằng cách phát lại Kafka. Khi số liệu lệch, MySQL là bên phân xử.
- **Không ghi song song vào nhiều DB (dual write).** Nếu ghi MySQL thành công mà MongoDB lỗi, hai bên sẽ lệch nhau mà không ai biết. Vì vậy job batch chỉ ghi MySQL; các nơi khác nhận thay đổi qua Kafka.
- **Bảng staging trong MySQL.** Spark JDBC chỉ biết INSERT, và ghi theo từng partition nên có thể dừng giữa chừng. Spark ghi vào bảng nháp, rồi một câu SQL duy nhất gộp sang bảng thật trong một transaction, nên bảng thật không bao giờ ở trạng thái ghi dở.
- **Schema Registry giữ hợp đồng dữ liệu giữa producer và consumer.** Mỗi message chỉ mang schema ID thay vì cả schema. Khi sửa schema, registry kiểm tra tương thích (mặc định `BACKWARD`), nên consumer cũ không bị vỡ.
- **Chạy lại không trùng (idempotent) ở mọi bước:**
    - Batch: upsert theo khóa chính.
    - Trigger: chỉ ghi log khi giá trị đổi.
    - Producer: at-least-once, có watermark.
    - Bên nhận: upsert theo `id`, nên message trùng không tạo bản ghi trùng.

## Công nghệ

PySpark 3.5 · MySQL 8.0 · MongoDB (Mongo Spark Connector 10.5) · Redis · Kafka + Schema Registry (Avro) · Iceberg trên MinIO · Trino · Airflow · Docker
