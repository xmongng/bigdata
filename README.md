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
- Giao diện quản lý file chạy cùng container `ingestion-api` trên VM2 tại `http://192.168.1.197:8000/` (tự chuyển tới `/drive`): tạo và upload cả thư mục, upload nhiều JSON, xem tiến trình riêng, tải xuống, đổi tên hoặc xóa từng file. Trình duyệt gọi API tương đối trên VM2; server VM2 kết nối MinIO/Kafka ở VM1 theo `.env.vm2-apps`. Thư mục và danh sách file lưu trong SQLite outbox; file thật vẫn lưu MinIO Bronze và gửi Kafka như luồng ingest hiện có.
- `services/query-api/`: FastAPI truy vấn bảng Iceberg qua Trino (ẩn bản ghi tombstone).
- `services/dashboard/`: Giao diện web dashboard (tách riêng từ bản trước để tích hợp với `ingestion-api` và `query-api`).
- `pipelines/spark/`: Spark Structured Streaming đọc Kafka → tải JSON từ MinIO → chuẩn hóa → MERGE vào bảng Iceberg qua Polaris.
- `infrastructure/`: Docker Compose cho VM1/VM2, Kafka topic script, Polaris catalog provisioning, PostgreSQL init schema, Trino Iceberg catalog.
- `configs/`: Template biến môi trường `.env.example` cho từng cụm (`vm1`, `vm2-apps`, `vm2-spark`).
- `sql/`: DDL bảng Silver (`sql/silver/articles.sql`) và truy vấn Gold mẫu (`sql/gold/topic_stats.sql`).
- `scripts/`: Script kiểm thử local, quét secret, smoke test E2E, kiểm tra trạng thái 2 VM và benchmark.

## Bật, tắt và theo dõi từng luồng

Các lệnh dưới đây chạy trong thư mục `~/bigdata` trên đúng VM được ghi ở đầu mỗi phần.
Dùng `docker compose stop` để tắt và giữ nguyên container, volume, checkpoint và dữ liệu.
Khi bật lại, dùng `docker compose up -d`; lệnh này cũng tạo lại container còn thiếu nhưng không xóa volume.

Không dùng `docker compose down -v` trong vận hành thông thường vì tùy chọn `-v` xóa volume dữ liệu.

### Quan hệ giữa các luồng

| Luồng | Dịch vụ cần chạy |
| --- | --- |
| Web Drive và upload | VM1: `minio`, `kafka`; VM2: `ingestion-api` |
| Spark xử lý realtime | VM1: `minio`, `kafka`, `postgres`, `polaris`; VM2: `spark-master`, `spark-worker`, `spark-streaming` |
| Đọc dữ liệu Iceberg | VM1: `minio`, `postgres`, `polaris`; VM2: `trino`, `query-api` |
| Lịch sử Spark | VM2: `spark-history` |
| Toàn bộ end-to-end | Tất cả dịch vụ VM1, Spark VM2 và Apps VM2 |

### 1. Hạ tầng lõi trên VM1

Chạy trên VM1 `master` (`192.168.1.195`):

```bash
cd ~/bigdata
VM1_ENV_FILE=/home/hduser/.env.vm1
VM1_COMPOSE_FILE=infrastructure/docker/compose.vm1.yaml

# Bật toàn bộ MinIO, Kafka, Kafka UI, PostgreSQL và Polaris
docker compose --env-file "$VM1_ENV_FILE" -f "$VM1_COMPOSE_FILE" up -d

# Xem trạng thái
docker compose --env-file "$VM1_ENV_FILE" -f "$VM1_COMPOSE_FILE" ps -a
```

Tạo topic Kafka lần đầu hoặc kiểm tra topic đã tồn tại:

```bash
docker compose --env-file "$VM1_ENV_FILE" -f "$VM1_COMPOSE_FILE" exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --create --if-not-exists \
  --topic vn-news-events \
  --partitions 8 \
  --replication-factor 1

docker compose --env-file "$VM1_ENV_FILE" -f "$VM1_COMPOSE_FILE" exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --describe --topic vn-news-events
```

Tắt toàn bộ VM1 sau khi đã tắt các luồng trên VM2:

```bash
docker compose --env-file "$VM1_ENV_FILE" -f "$VM1_COMPOSE_FILE" stop
```

Bật lại và xem log:

```bash
docker compose --env-file "$VM1_ENV_FILE" -f "$VM1_COMPOSE_FILE" up -d
docker compose --env-file "$VM1_ENV_FILE" -f "$VM1_COMPOSE_FILE" logs -f --tail=100 minio kafka postgres polaris
```

Nhấn `Ctrl+C` chỉ thoát màn hình log, không dừng container.

### 2. Web Drive và luồng upload trên VM2

Web Drive chạy chung trong `ingestion-api`. Luồng này nhận file, lưu Bronze vào MinIO trên VM1 và phát event vào Kafka.

Chạy trên VM2 `slave02` (`192.168.1.197`):

```bash
cd ~/bigdata
VM2_APPS_ENV_FILE=/home/hduser/.env.vm2-apps
VM2_APPS_COMPOSE_FILE=infrastructure/docker/compose.vm2-apps.yaml

# Bật riêng Web Drive + ingestion-api, không khởi động Trino
docker compose --env-file "$VM2_APPS_ENV_FILE" -f "$VM2_APPS_COMPOSE_FILE" \
  up -d --no-deps ingestion-api

# Kiểm tra
curl -fsS http://127.0.0.1:8000/health
docker compose --env-file "$VM2_APPS_ENV_FILE" -f "$VM2_APPS_COMPOSE_FILE" ps ingestion-api
```

Địa chỉ sử dụng:

- Trên VM2: `http://127.0.0.1:8000/`
- Từ máy khác trong LAN: `http://192.168.1.197:8000/`
- OpenAPI: `http://192.168.1.197:8000/docs`

Tắt, bật lại, restart và xem log riêng Web Drive:

```bash
# Tắt nhưng giữ volume SQLite và dữ liệu
docker compose --env-file "$VM2_APPS_ENV_FILE" -f "$VM2_APPS_COMPOSE_FILE" stop ingestion-api

# Bật lại
docker compose --env-file "$VM2_APPS_ENV_FILE" -f "$VM2_APPS_COMPOSE_FILE" up -d --no-deps ingestion-api

# Restart khi chỉ đổi file Python/HTML/CSS/JS đang bind mount
docker compose --env-file "$VM2_APPS_ENV_FILE" -f "$VM2_APPS_COMPOSE_FILE" restart ingestion-api

# Theo dõi log
docker compose --env-file "$VM2_APPS_ENV_FILE" -f "$VM2_APPS_COMPOSE_FILE" logs -f --tail=100 ingestion-api
```

Khi cập nhật Dockerfile hoặc dependency của Web Drive, dùng script build và triển khai riêng:

```bash
cd ~/bigdata
bash scripts/deploy-drive-vm2.sh
```

Script trên chỉ build và cập nhật `ingestion-api`; không restart Trino, Query API hoặc Spark.

### 3. Spark Streaming trên VM2

Spark đọc topic Kafka, tải file Bronze từ MinIO và ghi Iceberg qua Polaris. Hạ tầng VM1 phải chạy trước.

```bash
cd ~/bigdata
VM2_SPARK_ENV_FILE=/home/hduser/.env.vm2-spark
VM2_SPARK_COMPOSE_FILE=infrastructure/docker/compose.vm2-spark.yaml

# Bật cluster, History Server và luồng streaming
docker compose --env-file "$VM2_SPARK_ENV_FILE" -f "$VM2_SPARK_COMPOSE_FILE" \
  up -d spark-master spark-worker spark-history spark-streaming

# Xem trạng thái và log xử lý realtime
docker compose --env-file "$VM2_SPARK_ENV_FILE" -f "$VM2_SPARK_COMPOSE_FILE" ps -a
docker compose --env-file "$VM2_SPARK_ENV_FILE" -f "$VM2_SPARK_COMPOSE_FILE" \
  logs -f --tail=100 spark-streaming
```

Tạm dừng riêng việc tiêu thụ Kafka nhưng vẫn giữ Spark Master, Worker và History UI:

```bash
docker compose --env-file "$VM2_SPARK_ENV_FILE" -f "$VM2_SPARK_COMPOSE_FILE" stop spark-streaming
```

Bật lại streaming từ checkpoint cũ:

```bash
docker compose --env-file "$VM2_SPARK_ENV_FILE" -f "$VM2_SPARK_COMPOSE_FILE" \
  up -d spark-master spark-worker spark-streaming
```

Tắt toàn bộ cụm Spark, vẫn giữ checkpoint, event log và audit log:

```bash
docker compose --env-file "$VM2_SPARK_ENV_FILE" -f "$VM2_SPARK_COMPOSE_FILE" \
  stop spark-streaming spark-worker spark-master spark-history
```

Các giao diện theo dõi:

- Spark Master: `http://192.168.1.197:8080`
- Spark Worker: `http://192.168.1.197:8081`
- Streaming App: `http://192.168.1.197:4040`
- Spark History: `http://192.168.1.197:18080`

### 4. Trino và Query API trên VM2

Luồng này đọc bảng Iceberg qua Polaris và MinIO. VM1 phải có `minio`, `postgres` và `polaris` đang chạy.

```bash
cd ~/bigdata
VM2_APPS_ENV_FILE=/home/hduser/.env.vm2-apps
VM2_APPS_COMPOSE_FILE=infrastructure/docker/compose.vm2-apps.yaml

# Bật Trino trước; Query API sẽ đợi Trino healthy
docker compose --env-file "$VM2_APPS_ENV_FILE" -f "$VM2_APPS_COMPOSE_FILE" up -d trino query-api

# Kiểm tra API đọc
curl -fsS http://127.0.0.1:8001/health
curl -fsS 'http://127.0.0.1:8001/articles?limit=5'
```

Tắt và bật lại luồng truy vấn:

```bash
docker compose --env-file "$VM2_APPS_ENV_FILE" -f "$VM2_APPS_COMPOSE_FILE" stop query-api trino
docker compose --env-file "$VM2_APPS_ENV_FILE" -f "$VM2_APPS_COMPOSE_FILE" up -d trino query-api
```

Xem log:

```bash
docker compose --env-file "$VM2_APPS_ENV_FILE" -f "$VM2_APPS_COMPOSE_FILE" logs -f --tail=100 trino query-api
```

Địa chỉ sử dụng:

- Query API: `http://192.168.1.197:8001/docs`
- Trino UI: `http://192.168.1.197:8082`

### 5. Bật toàn bộ hệ thống end-to-end

Thực hiện theo thứ tự sau.

Trên VM1:

```bash
cd ~/bigdata
docker compose --env-file /home/hduser/.env.vm1 \
  -f infrastructure/docker/compose.vm1.yaml up -d
```

Trên VM2:

```bash
cd ~/bigdata

docker compose --env-file /home/hduser/.env.vm2-spark \
  -f infrastructure/docker/compose.vm2-spark.yaml up -d

docker compose --env-file /home/hduser/.env.vm2-apps \
  -f infrastructure/docker/compose.vm2-apps.yaml up -d
```

Kiểm tra health và toàn bộ đường đi đọc:

```bash
curl -fsS http://127.0.0.1:8000/health
curl -fsS http://127.0.0.1:8001/health
python3 scripts/smoke_test.py
```

Kiểm thử ghi một bài qua Web/Ingestion → Kafka → Spark → Iceberg → Trino:

```bash
python3 scripts/smoke_test.py --write
```

### 6. Tắt toàn bộ hệ thống an toàn

Tắt VM2 trước để không còn producer, consumer hoặc query đang dùng VM1.

Trên VM2:

```bash
cd ~/bigdata

docker compose --env-file /home/hduser/.env.vm2-apps \
  -f infrastructure/docker/compose.vm2-apps.yaml stop ingestion-api query-api trino

docker compose --env-file /home/hduser/.env.vm2-spark \
  -f infrastructure/docker/compose.vm2-spark.yaml \
  stop spark-streaming spark-worker spark-master spark-history
```

Sau đó trên VM1:

```bash
cd ~/bigdata
docker compose --env-file /home/hduser/.env.vm1 \
  -f infrastructure/docker/compose.vm1.yaml stop
```

Các lệnh `stop` trên không xóa volume MinIO, Kafka, PostgreSQL, SQLite outbox, checkpoint Spark hoặc file log.

### 7. Kiểm tra nhanh khi có lỗi

```bash
# Chạy từ máy có SSH tới hai VM
bash scripts/ops.sh vm1 status
bash scripts/ops.sh vm2 status

# Trên từng VM: xem container đang chạy, đã dừng hoặc unhealthy
docker ps -a --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'

# Kiểm tra cổng từ Windows
# Test-NetConnection 192.168.1.195 -Port 9000
# Test-NetConnection 192.168.1.195 -Port 9092
# Test-NetConnection 192.168.1.197 -Port 8000
# Test-NetConnection 192.168.1.197 -Port 8001
```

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
