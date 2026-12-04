# Hướng dẫn Thiết lập Môi trường Dev Độc Lập, Dùng `screen` & Làm Chủ Vận Hành 2 VM

> **Mục tiêu tài liệu:** Giúp bạn (1) tách môi trường **Dev** hoàn toàn độc lập để không bao giờ ảnh hưởng tới **Production** đang chạy cho đội khác, (2) dùng **`screen`** trên Ubuntu để giữ tiến trình chạy ngầm an toàn khi tắt MacBook, và (3) tự tay cấu hình, bật/tắt, debug từng thành phần (API, Spark, Kafka, Trino, PostgreSQL, Iceberg) trên đúng máy cần chạy.

---

## Phần 1. Bản đồ máy & Phân biệt nơi chạy lệnh

| Máy | IP / Vai trò | Chạy những gì | Khi nào bạn thao tác trên máy này |
| :--- | :--- | :--- | :--- |
| **MacBook (máy cá nhân)** | Local | Git, IDE, unit test Python/Node, sửa code/config, chạy **Dev local** | Viết code, chạy `test_apis.py`, `unittest`, `check-local.sh`, `git commit/push`, hoặc SSH vào VM |
| **VM1 (`master`)** | `192.168.1.195` | MinIO (`:9000/9001`), Kafka (`:9092`), Kafka UI (`:8085`), PostgreSQL (`:5432`), Polaris (`:8181`) | Chỉnh topic/partition Kafka, kiểm tra MinIO/Postgres/Polaris, bật/tắt tầng dữ liệu lõi |
| **VM2 (`slave02`)** | `192.168.1.197` | Spark (`:8080/8081/4040/18080`), Trino (`:8082`), `ingestion-api` (`:8000`), `query-api` (`:8001`) | Chạy/rebuild API & Spark, chỉnh tài nguyên worker/driver, xem log Spark, chạy lệnh trong `screen` |

> **Quy tắc vàng:** Không bao giờ dùng `docker compose down -v`, `docker volume prune`, hay xóa thư mục `checkpoints` trên Production. Khi chỉ muốn dừng container mà giữ nguyên dữ liệu, luôn dùng `docker compose ... stop`.

---

## Phần 2. Thiết lập Môi trường Dev Độc Lập (Không đụng Production)

Hiện tại Production đang chạy trên VM1 và VM2. Để bạn sửa code và test thoải mái mà không làm tắt hoặc làm bẩn dữ liệu của đội khác, có **2 cách tách môi trường Dev**:

### Cách A: Dev API & Unit Test ngay trên MacBook (An toàn 100%, nhanh nhất)
Dùng khi bạn sửa logic API, validation, deduplication, outbox, hoặc Spark transformations:
- **Unit tests không cần Docker/VM:** chạy ngay trên MacBook bằng mock.
- **Nếu muốn chạy thử FastAPI thật trên MacBook** (cổng khác, SQLite outbox riêng, không đụng VM):
  ```bash
  cd ~/bigdata/vietnamese-news-lakehouse
  .venv/bin/uvicorn src.main:app --app-dir services/ingestion-api --reload --port 18000
  ```

### Cách B: Môi trường Dev End-to-End cô lập (Chạy song song với Production)
Nếu bạn muốn test **full luồng** (API → Kafka → Spark → Iceberg → Trino), **bắt buộc phải đổi toàn bộ tên tài nguyên** để không ghi đè vào Production.

#### Bảng đối chiếu cách ly Production vs. Dev

| Thành phần | Production (Đang chạy - KHÔNG SỬA) | Dev (Cô lập hoàn toàn) |
| :--- | :--- | :--- |
| **Git Branch** | `main` | Tạo nhánh riêng: `git checkout -b dev/<ten-tinh-nang>` |
| **Docker Compose Project** | `vnnews`, `vnnews-spark`, `vnnews-apps` | Thêm cờ `-p vnnews-dev-apps` / `-p vnnews-dev-spark` |
| **Container Names** | `spark-master`, `spark-worker`, `spark-streaming`, ... | Đổi tên hoặc bỏ `container_name` cứng khi chạy project `-p ...-dev` |
| **Docker Network** | `vnnews-spark-net`, `vnnews-apps-net` | `vnnews-dev-spark-net`, `vnnews-dev-apps-net` |
| **Ports trên VM2** | `8000`, `8001`, `8082`, `8080`, `8081`, `4040`, `18080` | `18000`, `18001`, `18082`, `18080` *(hoặc port trống khác)* |
| **MinIO Bucket** | `vn-news-lake` | `vn-news-lake-dev` *(tạo bucket mới trên MinIO `:9001`)* |
| **Kafka Topic** | `vn-news-events` | `vn-news-events-dev` *(tạo topic riêng)* |
| **PostgreSQL Database / Schema** | `polaris` (`polaris_schema`, `app_outbox`) | Tạo DB riêng `polaris_dev` hoặc chỉ định `OUTBOX_DB` SQLite riêng `/tmp/outbox-dev.sqlite3` |
| **Iceberg Catalog / Table** | `lake.news_db.articles` & `articles_live` | `lake_dev.news_db_dev.articles` & `articles_live` *(hoặc warehouse `news_lake_dev`)* |
| **Spark Checkpoint & Logs** | `/home/hduser/news-spark/checkpoints` | `/home/hduser/news-spark-dev/checkpoints`, `spark-events`, `logs` |
| **File Env** | `/home/hduser/.env.vm2-apps`, `.env.vm2-spark` | `/home/hduser/.env.vm2-apps-dev`, `/home/hduser/.env.vm2-spark-dev` |

#### Các bước tạo tài nguyên Dev trên VM1 (chỉ làm 1 lần, không ảnh hưởng Production)
Chạy trên **VM1 (`192.168.1.195`)**:
```bash
# 1. Tạo Kafka topic riêng cho Dev (8 partitions)
docker exec vnnews-kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --create --if-not-exists \
  --topic vn-news-events-dev \
  --partitions 8 \
  --replication-factor 1

# Kiểm tra lại (sẽ thấy cả vn-news-events của Prod và vn-news-events-dev của Dev)
docker exec vnnews-kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 --list
```
2. Vào MinIO Console (`http://192.168.1.195:9001` hoặc dùng `mc`) tạo bucket **`vn-news-lake-dev`** (tuyệt đối không dùng chung `vn-news-lake`).
3. Trên **VM2 (`192.168.1.197`)**, tạo thư mục code & state riêng cho Dev để không đụng thư mục chạy Prod:
   ```bash
   mkdir -p ~/bigdata-dev ~/news-spark-dev/{checkpoints,spark-events,logs}
   ```

---

## Phần 3. Dùng `screen` trên Ubuntu để chạy ngầm an toàn

Khi bạn SSH từ MacBook vào VM1/VM2 và chạy các lệnh trực tiếp (chạy app Python thủ công, chạy script crawl, theo dõi log, chạy smoke test dài...), nếu **tắt MacBook hoặc rớt mạng**, tiến trình sẽ bị ngắt. Dùng **`screen`** trên Ubuntu để giữ nó chạy 24/7.

### 1. Cài đặt (nếu VM chưa có) — chạy trên VM1 hoặc VM2
```bash
sudo apt update && sudo apt install -y screen
```

### 2. Các thao tác `screen` bắt buộc nhớ
| Mục đích | Lệnh / Phím tắt |
| :--- | :--- |
| **Tạo phiên mới** (đặt tên rõ ràng, vd `dev-api`) | `screen -S dev-api` |
| **Thoát ra ngoài nhưng giữ chạy ngầm** (*Detach*) | Nhấn **`Ctrl + A`**, thả ra, rồi nhấn **`D`** |
| **Xem danh sách các phiên đang chạy** | `screen -ls` |
| **Quay lại xem màn hình đang chạy** (*Reattach*) | `screen -r dev-api` |
| **Lấy lại quyền điều khiển nếu lần trước rớt mạng** | `screen -d -r dev-api` |
| **Tắt hẳn phiên `screen` khi xong việc** | Vào trong phiên đó rồi gõ `exit` |

### 3. Quy tắc dùng `screen` khi làm việc nhóm
- **Đặt tên gắn chữ `dev-`** (ví dụ: `dev-ingestion`, `dev-spark`, `dev-crawl`) để không nhầm với phiên của người khác.
- **Không bao giờ kill phiên `screen` của người khác** khi thấy trong `screen -ls`.

---

## Phần 4. Tự tay cấu hình & chạy từng phần của dự án

Dưới đây là toàn bộ lệnh để bạn làm chủ từng thành phần theo đúng máy thực thi.

### A. Trên MacBook (Kiểm tra code trước khi đẩy lên VM)

```bash
cd ~/bigdata/vietnamese-news-lakehouse

# 1. Quét rò rỉ secret / credential
node scripts/scan-secrets.mjs

# 2. Chạy unit test API (FastAPI + Outbox)
.venv/bin/python -B scripts/test_apis.py

# 3. Chạy unit test Spark ETL (validation, dedup, MERGE)
(cd pipelines/spark && ../../.venv/bin/python -B -m unittest discover -s tests -v)

# 4. Kiểm tra syntax shell và Docker Compose
bash scripts/check-local.sh
```

---

### B. Trên VM1 (`ssh hduser@192.168.1.195`) — Tầng Lưu trữ & Hàng đợi

#### 1. Chỉnh cấu hình & kiểm tra Kafka Topic / Partition
File cấu hình mẫu trong repo: `infrastructure/kafka/topic.env`.
- **Xem thông số topic hiện tại:**
  ```bash
  docker exec vnnews-kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:19092 --describe --topic vn-news-events
  ```
- **Tăng số partition của 1 topic đang chạy** *(lưu ý: chỉ tăng được, không giảm được; nên thử trên topic `-dev` trước)*:
  ```bash
  docker exec vnnews-kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:19092 --alter --topic vn-news-events-dev --partitions 8
  ```
- **Xem message trực tiếp trong topic để debug** *(không ảnh hưởng consumer Spark)*:
  ```bash
  docker exec vnnews-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka:19092 --topic vn-news-events-dev --from-beginning --max-messages 5
  ```

#### 2. Kiểm tra PostgreSQL (Outbox, Hot Buffer & Polaris)
```bash
# Vào psql trong container Postgres (chỉ chạy lệnh SELECT để kiểm tra)
docker exec -it vnnews-postgres-1 psql -U polaris -d polaris -c "\dt app_outbox.*"

# Xem số lượng bài đang nằm ở Hot Buffer (chưa sync vs đã sync Iceberg)
docker exec -it vnnews-postgres-1 psql -U polaris -d polaris \
  -c "SELECT synced_to_iceberg, is_deleted, COUNT(*) FROM app_outbox.article_buffer GROUP BY 1, 2;"
```

#### 3. Bật / Xem log / Dừng hạ tầng lõi VM1
File Compose: `infrastructure/docker/compose.vm1.yaml` | File env mẫu: `configs/vm1.env.example`.
```bash
cd ~/bigdata   # (hoặc thư mục chứa code đang deploy trên VM1)
docker compose --env-file /home/hduser/.env.vm1 -f infrastructure/docker/compose.vm1.yaml ps -a
docker compose --env-file /home/hduser/.env.vm1 -f infrastructure/docker/compose.vm1.yaml logs -f --tail=50 kafka minio polaris postgres
```
*(Bật lại nếu thiếu container: thay `logs ...` bằng `up -d`; dừng an toàn không mất dữ liệu: dùng `stop`).*

---

### C. Trên VM2 (`ssh hduser@192.168.1.197`) — Spark, API & Trino

#### 1. Chỉnh cấu hình & chạy Spark Streaming
Các file cần nắm:
- **File env (`configs/vm2-spark.env.example`):**
  - Tài nguyên: `SPARK_DRIVER_MEMORY`, `SPARK_EXECUTOR_MEMORY`, `SPARK_EXECUTOR_CORES`, `SPARK_TOTAL_EXECUTOR_CORES`
  - Tốc độ gom batch: `SPARK_TRIGGER_INTERVAL` (`5 seconds`), `SPARK_MAX_OFFSETS_PER_TRIGGER` (`100`)
  - Bảng đích & checkpoint: `ICEBERG_CATALOG`, `ICEBERG_NAMESPACE`, `ICEBERG_TABLE`, `SPARK_CHECKPOINT`
- **File Compose (`infrastructure/docker/compose.vm2-spark.yaml`):**
  - Giới hạn Docker: `--cores`, `--memory`, `mem_limit`, `cpus` của `spark-worker`, `spark-streaming`.
- **File submit (`pipelines/spark/run.sh`):**
  - Danh sách JAR offline bắt buộc và tham số `spark-submit`.

**Các lệnh vận hành Spark trên VM2:**
```bash
cd ~/bigdata
ENV_SPARK=/home/hduser/.env.vm2-spark
COMPOSE_SPARK=infrastructure/docker/compose.vm2-spark.yaml

# Bật toàn bộ cụm Spark (Master, Worker, History Server, Streaming)
docker compose --env-file "$ENV_SPARK" -f "$COMPOSE_SPARK" up -d

# Nếu bạn vừa sửa code trong pipelines/spark/src/ hoặc sửa .env/.sh:
# Rebuild (nếu đổi Dockerfile) và recreate riêng spark-streaming:
docker compose --env-file "$ENV_SPARK" -f "$COMPOSE_SPARK" up -d --build spark-streaming

# Xem log realtime của Spark Streaming
docker compose --env-file "$ENV_SPARK" -f "$COMPOSE_SPARK" logs -f --tail=100 spark-streaming

# Xem audit log từng micro-batch (JSONL)
tail -f /home/hduser/news-spark/logs/streaming-audit.jsonl

# Tạm dừng chỉ job streaming (giữ Master/Worker/History)
docker compose --env-file "$ENV_SPARK" -f "$COMPOSE_SPARK" stop spark-streaming
```

#### 2. Chỉnh cấu hình & chạy Ingestion API + Query API + Trino
Các file cần nắm:
- **File env (`configs/vm2-apps.env.example`):**
  - Cổng: `INGESTION_API_PORT` (`8000`), `QUERY_API_PORT` (`8001`), `TRINO_UI_PORT` (`8082`)
  - Outbox & Hot Buffer: `DATABASE_URL` (PostgreSQL) hoặc `OUTBOX_DB` (SQLite)
  - Bảng truy vấn: `TRINO_CATALOG`, `TRINO_SCHEMA`, `TRINO_TABLE` (`articles_live` hoặc `articles`)
- **File Compose (`infrastructure/docker/compose.vm2-apps.yaml`):**
  - Mount source `./services/ingestion-api/src:/app/src:ro`, `./services/query-api/src:/app/src:ro` và `mem_limit` của Trino (`4g`).

**Các lệnh vận hành Apps & Trino bằng Docker trên VM2:**
```bash
cd ~/bigdata
ENV_APPS=/home/hduser/.env.vm2-apps
COMPOSE_APPS=infrastructure/docker/compose.vm2-apps.yaml

# Bật Trino, Ingestion API, Query API
docker compose --env-file "$ENV_APPS" -f "$COMPOSE_APPS" up -d

# Nếu vừa sửa code Python của ingestion-api hoặc query-api (và cần cài thêm thư viện mới thì thêm --build):
docker compose --env-file "$ENV_APPS" -f "$COMPOSE_APPS" up -d --build ingestion-api query-api

# Xem log API
docker compose --env-file "$ENV_APPS" -f "$COMPOSE_APPS" logs -f --tail=100 ingestion-api query-api trino
```

#### 3. Cách tự chạy API trực tiếp bằng Python + `screen` (Khi bạn Dev/Debug nhanh trên VM2)
Nếu bạn đang sửa code ở `~/bigdata-dev` và muốn chạy API trực tiếp bằng `uvicorn` trên cổng Dev (`18000`, `18001`) mà không cần build Docker:

```bash
# Bước 1: Mở screen riêng cho Dev API
screen -S dev-api

# Bước 2: Nạp biến môi trường Dev (trỏ vào bucket/topic/outbox Dev)
set -a
source /home/hduser/.env.vm2-apps-dev
set +a

# Bước 3: Chạy Ingestion API cổng 18000 (auto-reload khi sửa file)
cd ~/bigdata-dev/services/ingestion-api
python3 -m uvicorn src.main:app --host 0.0.0.0 --port 18000 --reload

# Bước 4: Nhấn Ctrl + A rồi D để thoát ra mà API Dev vẫn chạy ngầm!
```
*(Tương tự, bạn có thể mở `screen -S dev-query` và chạy `python3 -m uvicorn src.main:app --host 0.0.0.0 --port 18001 --reload` trong `~/bigdata-dev/services/query-api`).*

#### 4. Khởi tạo bảng Iceberg & View Trino (khi tạo môi trường mới / Dev mới)
- **Tạo bảng Iceberg Silver** (`sql/silver/articles.sql`) bằng Spark SQL.
- **Tạo View hợp nhất `articles_live`** (`sql/silver/articles_live_view.sql`) bằng Trino CLI:
  ```bash
  docker exec -i vnnews-apps-trino-1 trino < sql/silver/articles_live_view.sql
  ```

---

## Phần 5. Checklist kiểm tra nhanh sau mỗi lần chỉnh cấu hình

1. **Kiểm tra Health của APIs (trên VM2):**
   ```bash
   curl -fsS http://192.168.1.197:8000/health
   curl -fsS http://192.168.1.197:8001/health
   curl -fsS 'http://192.168.1.197:8001/articles?limit=5'
   ```
2. **Kiểm tra Web UIs trực quan:**
   - Web Drive (Upload/Quản lý file): `http://192.168.1.197:8000/drive`
   - Query API Docs (Swagger): `http://192.168.1.197:8001/docs`
   - Trino UI: `http://192.168.1.197:8082`
   - Spark Master / Worker / Streaming / History: `http://192.168.1.197:8080`, `:8081`, `:4040`, `:18080`
   - Kafka UI: `http://192.168.1.195:8085`
   - MinIO Console: `http://192.168.1.195:9001`
3. **Chạy Smoke Test E2E (đọc an toàn):**
   ```bash
   python3 scripts/smoke_test.py
   ```
   *(Chỉ thêm `--write` khi bạn muốn test ghi 1 bài mẫu tổng hợp qua toàn bộ luồng).*

---

## Phần 6. Nhật ký thiết lập & Lệnh vận hành Môi trường Dev đã dựng sẵn

Môi trường Dev đã được dựng song song và kiểm chứng end-to-end (không ảnh hưởng Production):

### 1. Tài nguyên Dev đã tách biệt
- **VM1 (`192.168.1.195`):**
  - Kafka topic: `vn-news-events-dev` (4 partitions, replication 1)
  - MinIO bucket: `vn-news-lake-dev`
  - PostgreSQL DB: `app_dev` (schema `app_outbox`)
  - Polaris catalog: `news_lake_dev` (`s3://vn-news-lake-dev/iceberg_warehouse/`)
- **VM2 (`192.168.1.197`):**
  - Code Dev: `/home/hduser/bigdata-dev`
  - State & Logs Dev: `/home/hduser/news-spark-dev/{checkpoints,spark-events,logs}`
  - Env files: `/home/hduser/.env.vm2-apps-dev`, `/home/hduser/.env.vm2-spark-dev`
  - Cổng Dev (không trùng Prod): Ingestion API `:18000`, Query API `:18001`, Trino `:18082`, Spark Master `:17077` / UI `:18088`, Spark Worker `:18081`, Streaming UI `:14040`.
  - Phiên `screen` theo dõi log Spark Dev: `dev-spark-logs`.

### 2. Lệnh sử dụng nhanh môi trường Dev trên VM2 (`ssh hduser@192.168.1.197`)
```bash
cd /home/hduser/bigdata-dev

# Bật / cập nhật cụm Spark Dev
docker compose --env-file /home/hduser/.env.vm2-spark-dev -f infrastructure/docker/compose.vm2-spark.dev.yaml up -d

# Bật / cập nhật cụm Apps & Trino Dev
docker compose --env-file /home/hduser/.env.vm2-apps-dev -f infrastructure/docker/compose.vm2-apps.dev.yaml up -d

# Xem log Spark Dev trong screen đã tạo sẵn (thoát bằng Ctrl+A rồi D)
screen -r dev-spark-logs

# Tắt tạm môi trường Dev (không mất dữ liệu, không đụng Production)
docker compose --env-file /home/hduser/.env.vm2-apps-dev -f infrastructure/docker/compose.vm2-apps.dev.yaml stop
docker compose --env-file /home/hduser/.env.vm2-spark-dev -f infrastructure/docker/compose.vm2-spark.dev.yaml stop
```

### 3. Kết quả nghiệm thu Dev (2026-12-04)
- `GET http://192.168.1.197:18000/health` & `:18001/health`: `200 OK`
- `POST http://192.168.1.197:18000/articles` (`dev-smoke-001`): `202 Accepted`
- `GET http://192.168.1.197:18001/articles?article_id=dev-smoke-001`: trả về ngay qua Hot Buffer (`app_dev`)
- `lake_dev.news_db_dev.articles` trên `trino-dev`: xác nhận Spark Streaming Dev đã `MERGE` thành công (`batch_id = 1`, `status = OK`)
