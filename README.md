# Vietnamese News Lakehouse

Hệ thống Lakehouse xử lý tin tức tiếng Việt theo luồng realtime trên kiến trúc **2 VM** (1 phiên bản mã nguồn thống nhất, quản lý lịch sử bằng Git).

## Kiến trúc 2 VM

| Máy ảo | IP LAN | Thành phần & Cổng Web UI | Compose file |
| --- | --- | --- | --- |
| **VM1 (`master`)** | `192.168.1.195` | MinIO (`:9000`, Console `:9001`), Kafka (`:9092`), Kafka UI (`:8085`), Polaris (`:8181`), PostgreSQL (`:5432` nội bộ) | `infrastructure/docker/compose.vm1.yaml` |
| **VM2 (`slave02`)** | `192.168.1.197` | Spark 3.5.7 Master (`:8080`), Worker (`:8081`), Streaming App UI (`:4040`), History Server (`:18080`) | `infrastructure/docker/compose.vm2-spark.yaml` |
| **VM2 (`slave02`)** | `192.168.1.197` | Trino 484 (Web UI `:8082`), `ingestion-api` (`:8000`), `query-api` (`:8001`) | `infrastructure/docker/compose.vm2-apps.yaml` |

- [Kiến trúc hệ thống](docs/architecture.md) và [Sơ đồ tương tác HTML](docs/architecture-diagram.html)
- [Hướng dẫn triển khai & vận hành 2 VM](docs/operations.md)
- [Checklist nghiệm thu](docs/readiness.md) và [Bảo mật & Git private](docs/security.md)
- [Hướng dẫn đọc hiểu code](docs/learning-guide.md)

## Cấu trúc thư mục

- `services/ingestion-api/`: FastAPI nhận upload/CRUD, ghi Outbox (SQLite hiện tại, dự kiến chuyển sang PostgreSQL), lưu Bronze lên MinIO và phát Kafka event.
- `services/query-api/`: FastAPI truy vấn bảng Iceberg qua Trino (ẩn bản ghi tombstone).
- `services/dashboard/`: Giao diện web dashboard (tách riêng từ bản trước để tích hợp với `ingestion-api` và `query-api`).
- `pipelines/spark/`: Spark Structured Streaming đọc Kafka → tải JSON từ MinIO → chuẩn hóa → MERGE vào bảng Iceberg qua Polaris.
- `infrastructure/`: Docker Compose cho VM1/VM2, Kafka topic script, Polaris catalog provisioning, PostgreSQL init schema, Trino Iceberg catalog.
- `configs/`: Template biến môi trường `.env.example` cho từng cụm (`vm1`, `vm2-apps`, `vm2-spark`).
- `sql/`: DDL bảng Silver (`sql/silver/articles.sql`) và truy vấn Gold mẫu (`sql/gold/topic_stats.sql`).
- `scripts/`: Script kiểm thử local, quét secret, smoke test E2E, kiểm tra trạng thái 2 VM và benchmark.

## Kiểm tra local (Windows / macOS)

Yêu cầu Python 3.12+ và Node 22+:

```bash
node scripts/scan-secrets.mjs
python -B scripts/test_apis.py
(cd pipelines/spark && python -B -m unittest discover -s tests)
```

Để kiểm tra syntax shell và toàn bộ Docker Compose (Git Bash / macOS / Linux):

```bash
bash scripts/check-local.sh
```
