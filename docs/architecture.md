# Kiến trúc Vietnamese News Lakehouse (2 VM)

```mermaid
flowchart LR
  CLIENT[Client / Dashboard] -->|POST/PUT/DELETE :8000| INGEST[VM2 Ingestion API + Outbox]
  INGEST -->|S3 PUT raw JSON| MINIO[VM1 MinIO Bronze :9000]
  INGEST -->|Publish event| KAFKA[VM1 Kafka :9092]
  KAFKA --> SPARK[VM2 Spark Streaming]
  SPARK -->|GET raw JSON| MINIO
  SPARK -->|Iceberg MERGE Parquet| MINIO
  SPARK -->|REST Catalog commit| POLARIS[VM1 Polaris :8181]
  POLARIS --> PG[VM1 PostgreSQL :5432]
  CLIENT -->|GET :8001| QUERY[VM2 Query API]
  QUERY -->|SQL trino:8080| TRINO[VM2 Trino]
  TRINO -->|Metadata| POLARIS
  TRINO -->|Read Parquet| MINIO
```

## Phân vai 2 VM

- **VM1 (`master` — `192.168.1.195`)**: Lưu trữ và điều phối hạ tầng (`MinIO`, `Kafka`, `Apache Polaris`, `PostgreSQL`).
  - PostgreSQL hiện lưu metadata cho Polaris và là đích dự kiến để thay thế SQLite outbox của `ingestion-api`.
- **VM2 (`slave02` — `192.168.1.197`)**: Ứng dụng, xử lý streaming và truy vấn (`Spark 3.5.7`, `Trino 484`, `ingestion-api`, `query-api`).
  - Spark Master UI dùng cổng host `:8080`, nên Trino chỉ mở cổng `:8080` trong mạng nội bộ Docker (`trino:8080`).

Xem thêm sơ đồ tương tác chi tiết tại [architecture-diagram.html](architecture-diagram.html).
