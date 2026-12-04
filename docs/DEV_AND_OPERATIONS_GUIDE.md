# Sổ tay Kiến trúc, Cấu hình & Vận hành (Production & Dev)

> **Phạm vi tài liệu:** Tài liệu tham chiếu chuẩn về **vị trí chạy lệnh**, **cách dùng SSH / `screen` / Docker**, **bản đồ phân tách Production vs. Dev**, và **bảng cấu hình hệ thống**. Để xem quy trình từng bước khi sửa code và deploy, xem [STEP_BY_STEP_IMPLEMENTATION.md](STEP_BY_STEP_IMPLEMENTATION.md).

---

## 1. Hiểu đúng nơi chạy lệnh: MacBook vs. SSH vs. `screen` vs. Docker

| Công cụ / Nơi chạy | Bản chất | Tắt MacBook có chạy tiếp không? | Dùng khi nào trong dự án này |
| :--- | :--- | :--- | :--- |
| **Terminal trên MacBook** | Chạy trực tiếp trên máy cá nhân của bạn | ❌ Dừng | Viết code, chạy unit test (`test_apis.py`, `unittest`), quét secret, `git commit/push`, `rsync`, hoặc mở trình duyệt xem UI |
| **SSH vào VM1 / VM2** | Mở cửa sổ điều khiển từ xa vào Ubuntu Server | ❌ Phiên SSH đóng *(tiến trình thường chạy trong SSH sẽ chết)* | Gõ lệnh quản trị Docker, kiểm tra file, mở `screen` |
| **`docker compose ... up -d`** | Chạy container ngầm dưới quyền Docker Daemon của VM | ✅ **Vẫn chạy 24/7** | Chạy toàn bộ dịch vụ chính (Kafka, MinIO, Postgres, Polaris, Spark, Trino, APIs). **Không cần** bọc trong `screen` |
| **`screen` trên Ubuntu** | Tạo cửa sổ terminal ảo sống ngay trên VM | ✅ **Vẫn chạy 24/7** | Chạy lệnh Python thủ công (`uvicorn --reload`), script crawl, theo dõi `logs -f`, hoặc chạy tác vụ dài ngoài Docker |

### Các lệnh `screen` bắt buộc nhớ (chạy trên VM1 hoặc VM2)
```bash
screen -S dev-api          # Tạo phiên mới tên dev-api
# ... gõ lệnh cần chạy bên trong ...
# Thoát ra ngoài mà vẫn giữ chạy ngầm: nhấn Ctrl + A, thả ra, rồi nhấn D

screen -ls                 # Xem danh sách các phiên đang chạy
screen -r dev-api          # Quay lại màn hình của phiên dev-api
screen -d -r dev-api       # Lấy lại phiên nếu lần trước bị rớt mạng
# Để tắt hẳn phiên screen: vào lại phiên đó rồi gõ exit
```

> **Quy tắc làm việc nhóm:** Chỉ thao tác trên các phiên `screen` mang tiền tố `dev-*` của bạn; không kill phiên của người khác.

---

## 2. Bản đồ Tài nguyên: Production vs. Dev (Cách ly 100%)

Cả **Production** và **Dev** chạy song song trên cùng 2 VM nhưng **tách biệt hoàn toàn** về cổng, thư mục, topic, bucket, database và catalog:

### Trên VM1 (`ssh hduser@192.168.1.195`) — Lưu trữ & Hàng đợi
Dùng chung 5 container lõi (`minio`, `kafka`, `kafka-ui`, `postgres`, `polaris`), tách dữ liệu bên trong:

| Thành phần | Production | Dev |
| :--- | :--- | :--- |
| **MinIO Bucket** (`:9000`, UI `:9001`) | `vn-news-lake` | `vn-news-lake-dev` |
| **Kafka Topic** (`:9092`, UI `:8085`) | `vn-news-events` (8 partitions) | `vn-news-events-dev` (4 partitions) |
| **PostgreSQL DB** (`:5432`) | `polaris` *(chứa `polaris_schema` + `app_outbox`)* | `app_dev` *(chứa `app_outbox` riêng cho Dev)* |
| **Polaris Catalog / Warehouse** (`:8181`) | `news_lake` (`s3://vn-news-lake/iceberg_warehouse/`) | `news_lake_dev` (`s3://vn-news-lake-dev/iceberg_warehouse/`) |

### Trên VM2 (`ssh hduser@192.168.1.197`) — Xử lý, API & Truy vấn

| Thành phần | Production (`~/bigdata`) | Dev (`~/bigdata-dev`) |
| :--- | :--- | :--- |
| **Thư mục code** | `/home/hduser/bigdata` | `/home/hduser/bigdata-dev` |
| **Thư mục Spark state** | `/home/hduser/news-spark` | `/home/hduser/news-spark-dev` |
| **File Env** | `~/.env.vm2-apps`, `~/.env.vm2-spark` | `~/.env.vm2-apps-dev`, `~/.env.vm2-spark-dev` |
| **Compose Apps** | `infrastructure/docker/compose.vm2-apps.yaml` | `infrastructure/docker/compose.vm2-apps.dev.yaml` |
| **Compose Spark** | `infrastructure/docker/compose.vm2-spark.yaml` | `infrastructure/docker/compose.vm2-spark.dev.yaml` |
| **Ingestion API + Web Drive** | `:8000` | `:18000` |
| **Query API** | `:8001` | `:18001` |
| **Trino UI / JDBC** | `:8082` | `:18082` |
| **Spark Master (RPC / UI)** | `:7077` / `:8080` | `:17077` / `:18088` |
| **Spark Worker UI** | `:8081` | `:18081` |
| **Spark Streaming UI** | `:4040` | `:14040` |
| **Spark History Server** | `:18080` | *(dùng chung hoặc xem audit JSONL)* |
| **Iceberg Table & Trino View** | `lake.news_db.articles` & `articles_live` | `lake_dev.news_db_dev.articles` & `articles_live` |

---

## 3. Bản đồ File Cấu hình (Chỉnh ở đâu cho việc gì)

| Muốn chỉnh | File trong repo | Thông số chính |
| :--- | :--- | :--- |
| **Tài nguyên & batch Spark** | [`configs/vm2-spark.env.example`](../configs/vm2-spark.env.example) / [`.dev.env.example`](../configs/vm2-spark.dev.env.example) | `SPARK_DRIVER_MEMORY`, `SPARK_EXECUTOR_MEMORY`, `SPARK_EXECUTOR_CORES`, `SPARK_MAX_OFFSETS_PER_TRIGGER`, `SPARK_TRIGGER_INTERVAL` |
| **Giới hạn container Spark** | [`compose.vm2-spark.yaml`](../infrastructure/docker/compose.vm2-spark.yaml) / [`.dev.yaml`](../infrastructure/docker/compose.vm2-spark.dev.yaml) | `cpus`, `mem_limit`, `--cores`, `--memory`, volume mounts |
| **Lệnh `spark-submit` & JARs** | [`pipelines/spark/run.sh`](../pipelines/spark/run.sh) | Danh sách offline JARs, `--driver-memory`, `--executor-cores` *(lưu ý luôn giữ line-ending **LF**, không để CRLF)* |
| **Logic ETL & ngưỡng an toàn** | [`pipelines/spark/src/`](../pipelines/spark/src/main.py) | `MAX_ROWS` (`10,000`), `MAX_TEXT_BYTES` (`20 MB`), `MAX_BYTES` (`10 MB`), `FIELDS`, `MERGE INTO` |
| **Kafka Topic & Partition** | [`infrastructure/kafka/topic.env`](../infrastructure/kafka/topic.env) | `KAFKA_TOPIC`, `KAFKA_TOPIC_PARTITIONS`, `KAFKA_TOPIC_REPLICATION_FACTOR` |
| **Cổng & Outbox API / Trino** | [`configs/vm2-apps.env.example`](../configs/vm2-apps.env.example) / [`.dev.env.example`](../configs/vm2-apps.dev.env.example) | `INGESTION_API_PORT`, `QUERY_API_PORT`, `TRINO_UI_PORT`, `DATABASE_URL`, `TRINO_CATALOG`, `TRINO_SCHEMA`, `TRINO_TABLE` |
| **Trino Catalogs** | [`infrastructure/trino/catalog/`](../infrastructure/trino/catalog/lake.properties) | `lake.properties`, `postgresql.properties` (Prod); `lake_dev.properties`, `postgresql_dev.properties` (Dev) |
| **DDL Bảng & View** | [`sql/silver/`](../sql/silver/articles.sql) | `articles.sql`, `articles_live_view.sql` (Prod); `articles_dev.sql`, `articles_live_view_dev.sql` (Dev) |

---

## 4. Lệnh Bật / Tắt / Kiểm tra nhanh trên từng VM

> **An toàn:** Không bao giờ dùng `docker compose down -v` vì sẽ xóa sạch volume dữ liệu. Luôn dùng `stop` để tạm dừng và giữ nguyên dữ liệu/checkpoint.

### Trên VM1 (`ssh hduser@192.168.1.195`)
```bash
cd ~/bigdata
# Xem trạng thái tất cả container lõi
docker compose --env-file /home/hduser/.env.vm1 -f infrastructure/docker/compose.vm1.yaml ps -a

# Bật lại nếu thiếu container (không ảnh hưởng dữ liệu đang có)
docker compose --env-file /home/hduser/.env.vm1 -f infrastructure/docker/compose.vm1.yaml up -d

# Kiểm tra topic Kafka (cả Prod và Dev)
docker exec vnnews-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list
```

### Trên VM2 (`ssh hduser@192.168.1.197`) — Môi trường Dev
```bash
cd /home/hduser/bigdata-dev

# Bật toàn bộ Dev (Spark + Trino + APIs)
docker compose --env-file /home/hduser/.env.vm2-spark-dev -f infrastructure/docker/compose.vm2-spark.dev.yaml up -d
docker compose --env-file /home/hduser/.env.vm2-apps-dev -f infrastructure/docker/compose.vm2-apps.dev.yaml up -d

# Xem log Spark Dev trong screen đã tạo sẵn (thoát bằng Ctrl+A rồi D)
screen -r dev-spark-logs

# Tắt tạm toàn bộ Dev để giải phóng RAM (giữ nguyên dữ liệu, không đụng Prod)
docker compose --env-file /home/hduser/.env.vm2-apps-dev -f infrastructure/docker/compose.vm2-apps.dev.yaml stop
docker compose --env-file /home/hduser/.env.vm2-spark-dev -f infrastructure/docker/compose.vm2-spark.dev.yaml stop
```

### Trên VM2 — Môi trường Production *(chỉ chạy khi cần bảo trì)*
```bash
cd /home/hduser/bigdata
docker compose --env-file /home/hduser/.env.vm2-spark -f infrastructure/docker/compose.vm2-spark.yaml ps -a
docker compose --env-file /home/hduser/.env.vm2-apps -f infrastructure/docker/compose.vm2-apps.yaml ps -a
```
