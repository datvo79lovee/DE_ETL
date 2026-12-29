# GitHub Archive CDC Pipeline

[![CI](https://github.com/datvo79lovee/DE_ETL/actions/workflows/ci.yml/badge.svg)](https://github.com/datvo79lovee/DE_ETL/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-3.5.9-E25A1C?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-4.4-231F20?logo=apachekafka&logoColor=white)
![Debezium](https://img.shields.io/badge/Debezium-3.7.1-6DB33F)

A data pipeline that loads hourly [GitHub Archive](https://www.gharchive.org/) data into MySQL, then automatically syncs every change to MongoDB and Redis using Change Data Capture (CDC).

**Key features**

- Loads data by the hour; reloading an hour creates no duplicates.
- Syncs inserts, updates and deletes.
- Records the status, row count and error of each load.
- Resumes from where it stopped when the stream restarts.

## Table of contents

- [Architecture](#architecture)
- [Requirements](#requirements)
- [Installation](#installation)
- [Usage](#usage)
- [Results](#results)
- [Troubleshooting](#troubleshooting)
- [Contributing and support](#contributing-and-support)
- [References](#references)

## Architecture

```mermaid
flowchart LR
    GH["GitHub Archive<br/>hourly JSON"] -->|"Spark batch"| MY[("MySQL")]
    MY -->|"binlog"| DBZ["Debezium"]
    DBZ --> KAF{{"Kafka"}}
    KAF --> SS["Spark Structured<br/>Streaming"]
    SS --> MG[("MongoDB")]
    SS --> RD[("Redis")]
```

| Component | Role |
| --- | --- |
| Spark batch | Reads one hour of JSON, removes duplicates and writes to MySQL |
| MySQL | Single source of truth |
| Debezium | Reads the binlog and sends each change to Kafka |
| Kafka | Stores and delivers changes, keyed by `id` to preserve order |
| Spark Structured Streaming | Takes the latest change for each `id`, then writes to or deletes from both targets |
| MongoDB, Redis | Targets, can be rebuilt from MySQL |

Design details: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) (in Vietnamese).

## Requirements

| Software | Version | Notes |
| --- | --- | --- |
| Python | 3.12 | Dependencies managed with [uv](https://docs.astral.sh/uv/) |
| Java | 17 | Runs Spark |
| Docker | | Runs Kafka and Debezium |
| MySQL | 8.0 | Binlog enabled with `binlog_format=ROW` and `binlog_row_image=FULL` |
| MongoDB, Redis | | Installed and running |

Python dependencies are listed in [pyproject.toml](pyproject.toml). The JDBC driver and the MongoDB Spark Connector are included in `lib/`.

## Installation

Commands use PowerShell and run from the repository root.

**1. Install dependencies and create the configuration file**

```powershell
uv sync
Copy-Item .env.example .env
```

Fill in your connection details in `.env`. `MYSQL_JAR_PATH` and `MONGO_JAR_PATH` must be absolute paths to the files in `lib/`. If MySQL does not run on port 3307, also change `database.port` in `connect/github-users.json`.

**2. Create the MySQL users**

```sql
CREATE USER 'etl_user'@'%' IDENTIFIED BY '<MYSQL_PASSWORD>';
GRANT ALL PRIVILEGES ON github_data.* TO 'etl_user'@'%';

CREATE USER 'debezium'@'%' IDENTIFIED BY '<DEBEZIUM_PASSWORD>';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT
    ON *.* TO 'debezium'@'%';
```

**3. Initialize the schemas**

> [!WARNING]
> This command deletes all data in the MySQL, MongoDB and Redis databases configured in `.env`, then recreates the schemas.

```powershell
cd src; $env:PYTHONPATH = "..;."; uv run python main.py; cd ..
```

**4. Start Kafka and Debezium**

```powershell
docker compose up -d kafka connect
```

Once Kafka Connect is ready, register the connector:

```powershell
curl.exe -X PUT -H "Content-Type: application/json" --data "@connect/github-users.json" http://localhost:8083/connectors/github-users/config
```

Check the status. Both the connector and its task must be `RUNNING`:

```powershell
curl.exe -s http://localhost:8083/connectors/github-users/status
```

## Usage

**1. Start the stream** in its own terminal; it runs continuously:

```powershell
cd src; $env:PYTHONPATH = "..;."; uv run python kafka/consumer.py
```

**2. Load one hour of data** by passing `--hour` in `YYYY-MM-DD-H` format (UTC):

```powershell
cd src; $env:PYTHONPATH = "..;."; uv run python spark/main.py --hour 2015-03-01-17
```

Two sample hours are included: `2015-03-01-17` and `2015-03-01-18`. For any other hour, download `https://data.gharchive.org/<hour>.json.gz` into `data/`.

**3. Check the load status**

```sql
SELECT batch_hour, status, rows_written FROM etl_batch_control;
```

```text
+---------------------+---------+--------------+
| batch_hour          | status  | rows_written |
+---------------------+---------+--------------+
| 2015-03-01 17:00:00 | SUCCESS |         9441 |
| 2015-03-01 18:00:00 | SUCCESS |         7146 |
+---------------------+---------+--------------+
```

## Results

Verified on a personal computer with the two sample hours: 49,350 events and 16,587 users.

| Scenario | Result |
| --- | --- |
| Reconciliation after loading | 16,587 records in all 3 systems, every value matches |
| Reloading an hour already loaded | 0 rows changed |
| Deleting the whole source table, then reloading | Both targets drop to 0, then recover in full |
| Writing data while the stream is stopped | Fully synced after restart, no duplicates |
| 11,030 pending messages | Processed in 1 batch in under 10 seconds |

## Troubleshooting

**The stream stops with `UnsatisfiedLinkError: NativeIO$Windows`**<br>
Spark on Windows needs `winutils.exe` and `hadoop.dll` (Hadoop 3.3). Put both files in one folder, for example `D:\hadoop\bin`, and add that folder to `Path`.

**The job ends with `Failed to delete: ...\Temp\spark-...`**<br>
Your data is not affected. Windows still holds the jar file when Spark cleans up its temporary folder.

**The stream shows no activity after writing**<br>
It is waiting for new changes in Kafka; it has not frozen.

**Should I delete the `checkpoint/` folder?**<br>
No. It stores the last position read from Kafka, so the stream can resume from the right place.

## Contributing and support

Report bugs or ask questions in [GitHub Issues](https://github.com/datvo79lovee/DE_ETL/issues). Pull requests must pass CI; run the linter locally first:

```powershell
uv run ruff check .
```

## References

- [GH Archive](https://www.gharchive.org/), the project's data source
- [Debezium connector for MySQL](https://debezium.io/documentation/reference/stable/connectors/mysql.html)
- [Spark Structured Streaming and Kafka](https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html)
