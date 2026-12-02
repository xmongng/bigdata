# Triển khai, Web UI & Quản lý Log trên 2 VM

## 1. Bảng Cổng & Địa chỉ Web UI Chuẩn Production

### VM1 (`master` — `192.168.1.195`)
| Dịch vụ | Địa chỉ / Cổng | Mục đích |
| --- | --- | --- |
| MinIO S3 API | `http://192.168.1.195:9000` | S3 API cho Bronze JSON & Iceberg Parquet |
| **MinIO Console** | `http://192.168.1.195:9001` | Xem trực tiếp bucket Bronze raw & Iceberg warehouse |
| Kafka Broker | `192.168.1.195:9092` | Broker LAN cho API & Spark |
| **Kafka UI** | `http://192.168.1.195:8085` | Xem topics, partitions, nội dung message, consumer offsets & lag |
| Apache Polaris | `http://192.168.1.195:8181` | Iceberg REST Catalog |
| PostgreSQL | `:5432` (chỉ nội bộ Docker) | Metadata Polaris (+ chuẩn bị thay SQLite outbox) |

### VM2 (`slave02` — `192.168.1.197`)
| Dịch vụ | Địa chỉ / Cổng | Mục đích |
| --- | --- | --- |
| **Web Drive + Ingestion API** | `http://192.168.1.197:8000/` (`/docs` cho API) | Tạo thư mục, upload JSON, theo dõi từng file và phát Kafka event |
| **Query API** | `http://192.168.1.197:8001/docs` | Truy vấn bài báo từ Iceberg qua Trino |
| **Spark Master UI** | `http://192.168.1.197:8080` | Giám sát Spark cluster, workers, CPU/RAM |
| **Spark Worker UI** | `http://192.168.1.197:8081` | Xem executor logs (`stdout`/`stderr`) |
| **Spark App UI (Live)** | `http://192.168.1.197:4040` | Xem live Structured Streaming batches, Kafka offset, SQL MERGE |
| **Spark History Server** | `http://192.168.1.197:18080` | Xem **toàn bộ lịch sử xử lý** của Spark (lưu 14 ngày, tự dọn) |
| **Trino Web UI** | `http://192.168.1.197:8082` | Xem lịch sử mọi câu SQL query & tốc độ đọc Iceberg |

---

## 2. Tổ chức lưu trữ Log & Mount Code

- **Container logs (Docker)**: Toàn bộ service trên cả VM1 & VM2 đều cấu hình `json-file` rotation (`max-size: 10m`, `max-file: 3`), không bao giờ làm đầy ổ cứng.
- **Spark Event Logs (lịch sử Web UI)**:
  - `spark-streaming` bật `spark.eventLog.enabled=true` + `spark.eventLog.rolling.enabled=true` (`64m/file`) ghi vào `/home/hduser/news-spark/spark-events` trên VM2.
  - `spark-history` mount thư mục đó ở chế độ `ro` để hiển thị trên `:18080` và tự động dọn log cũ hơn 14 ngày (`maxAge=14d`).
- **Batch Audit Log (JSONL)**:
  - Mỗi batch có dữ liệu hoặc gặp lỗi đều ghi 1 dòng JSON chuẩn (`ts`, `batch_id`, `status`, `unique_ids`, `duration_ms`, `error`) vào `/home/hduser/news-spark/logs/streaming-audit.jsonl` trên VM2.
- **Bind mount code**:
  - `compose.vm2-spark.yaml` và `compose.vm2-apps.yaml` mount trực tiếp `pipelines/spark/src`, `pipelines/spark/run.sh`, `services/ingestion-api/src`, `services/query-api/src` vào container (`:ro`). Khi cập nhật code chỉ cần sync + `docker compose restart`.

---

## 3. Đồng bộ code & Khởi chạy trên 2 VM

### Bước 1: Đồng bộ code từ Windows/Mac lên 2 VM
```bash
# Xem trước danh sách file sẽ đồng bộ (an toàn, không đụng .env)
bash scripts/sync-vms.sh all --dry-run
# Đồng bộ thật lên ~/bigdata trên cả VM1 và VM2
bash scripts/sync-vms.sh all
```

### Bước 2: Chuẩn bị thư mục state & file `.env` (chỉ làm 1 lần trên VM)
- Trên **VM1**: tạo `/home/hduser/.env.vm1` từ `configs/vm1.env.example`.
- Trên **VM2**:
  ```bash
  mkdir -p /home/hduser/news-spark/{checkpoints,spark-events,logs}
  ```
  Tạo `/home/hduser/.env.vm2-spark` (từ `configs/vm2-spark.env.example`) và `/home/hduser/.env.vm2-apps` (từ `configs/vm2-apps.env.example`).

### Bước 3: Khởi chạy Docker Compose
```bash
# Trên VM1 (~/bigdata)
docker compose --env-file /home/hduser/.env.vm1 -f infrastructure/docker/compose.vm1.yaml up -d
bash infrastructure/kafka/create-topic.sh

# Trên VM2 (~/bigdata) - Spark + History Server
docker compose --env-file /home/hduser/.env.vm2-spark -f infrastructure/docker/compose.vm2-spark.yaml build spark-streaming
docker compose --env-file /home/hduser/.env.vm2-spark -f infrastructure/docker/compose.vm2-spark.yaml up -d

# Trên VM2 (~/bigdata) - Trino + APIs
docker compose --env-file /home/hduser/.env.vm2-apps -f infrastructure/docker/compose.vm2-apps.yaml build
docker compose --env-file /home/hduser/.env.vm2-apps -f infrastructure/docker/compose.vm2-apps.yaml up -d
```

Chỉ cập nhật Web Drive và `ingestion-api` trên VM2, không restart Trino hoặc `query-api`:

```bash
cd ~/bigdata
bash scripts/deploy-drive-vm2.sh
```

Trong `/home/hduser/.env.vm2-apps`, đặt `VM2_BIND_IP=0.0.0.0` để mở được cả
`http://127.0.0.1:8000/drive` ngay trên VM2 và `http://192.168.1.197:8000/drive`
từ máy khác trong LAN. Các biến `MINIO_ENDPOINT` và `KAFKA_BOOTSTRAP` vẫn trỏ tới VM1.

## 4. Kiểm tra nhanh
```bash
bash scripts/ops.sh vm1 status
bash scripts/ops.sh vm2 status
python scripts/smoke_test.py
```
