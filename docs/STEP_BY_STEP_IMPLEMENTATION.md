# Vietnamese News Lakehouse V2 — triển khai từng bước

## Bước 1 — POST /articles → Outbox → Kafka

Baseline `main` tại `727e3dd`. Code và test local đã hoàn tất cho phạm vi bước này. Docker build, staging, integration và E2E đang chờ thực hiện.

### Code và luồng dữ liệu

| File | Hàm và trách nhiệm |
| --- | --- |
| [main.py](../services/ingestion-api/src/main.py) | `Article` nhận JSON có `article_id` và `title` dạng chuỗi. Bốn trường tùy chọn `source`, `category`, `clean_content`, `published_at` mặc định là chuỗi rỗng. `create()` gọi `article_key()` để trim ID và kiểm tra độ dài 1–256 ký tự. `mutate()` tạo UUID event và gọi `deliver()`. |
| [settings.py](../services/ingestion-api/src/settings.py) | `Settings.load()` lấy cấu hình Kafka, MinIO và đường dẫn SQLite từ env. Topic và bucket phải có hậu tố `-v2`. |
| [outbox.py](../services/ingestion-api/src/outbox.py) | `Outbox.add()` commit event vào SQLite trước khi gửi. `Outbox.deliver()` kiểm tra event cũ hơn đang chờ cùng key, gọi publisher và ghi `sent=1` sau xác nhận. `pending_ids()` liệt kê các event chưa gửi. |
| [adapters.py](../services/ingestion-api/src/adapters.py) | `create_outbox()` tạo S3 client và Kafka Producer. Closure `publish()` mã hóa key và event JSON thành bytes, gọi `produce()` và kiểm tra delivery callback sau `flush(9)`. Producer cấu hình `acks=all` và `enable.idempotence=True`. |

Ví dụ request `{"article_id":" news-1 ","title":"Tin thử"}` tạo Kafka key `news-1` và event sau. Event ID thực tế là UUID dạng hex.

```json
{"event_id":"<event-id>","op":"UPSERT","article":{"article_id":"news-1","title":"Tin thử","source":"","category":"","clean_content":"","published_at":""}}
```

Outbox nhận tuple `(article_id, event, None)`. Payload là `None` nên nhánh ghi Bronze không chạy. API trả `202 {"status":"accepted","op":"UPSERT","article_id":"news-1"}` sau Kafka ACK và cập nhật SQLite. Dữ liệu có thể chưa xuất hiện ở Iceberg hoặc GET. Input sai trả 422. Lỗi lưu SQLite trả 503. Lỗi giao Kafka trả 503 kèm `detail.event_ids` để đối soát và retry cùng DB. Mất ACK hoặc crash trước khi lưu `sent=1` có thể khiến cùng event được gửi lại. POST lại sẽ tạo event ID mới.

### Unit test trên máy phát triển

FastAPI TestClient chạy trong process Python, SQLite dùng file tạm thật. Test thay dependency outbox bằng instance có publisher và storage giả. Có thể kiểm tra HTTP, validation, event payload và trạng thái retry mà không cần VM, Docker, Kafka hay MinIO. Test mới kiểm tra ID chuẩn hóa, Kafka key và payload, 503 khi publish lỗi, retry cùng event sau khi mở lại SQLite, lần gọi tiếp theo bỏ qua event đã gửi và đường CRUD không ghi Bronze. Mock dừng ở publisher, nên broker ACK và kết nối container cần integration test riêng.

Từ root repo trên macOS/Linux với Python 3.12:

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements-test.txt
.venv/bin/python -B scripts/test_apis.py -v
.venv/bin/python -B scripts/test_apis.py ApiTests.test_post_article_retries_same_pending_event_without_bronze_write -v
```

Trên Windows dùng `py -3.12 -m venv .venv` và thay `.venv/bin/python` bằng `.venv\Scripts\python.exe`.

Đã chạy phiên này:

- `python3 -B scripts/test_apis.py` gặp lỗi thiếu FastAPI trong Python mặc định.
- `python3.12 -m venv /tmp/vnnews-step-venv` tạo môi trường tạm. `/tmp/vnnews-step-venv/bin/python -m pip install -r requirements-test.txt` thất bại lần đầu do DNS trong sandbox rồi thành công khi được cấp quyền mạng.
- `/tmp/vnnews-step-venv/bin/python -B scripts/test_apis.py` đạt 5/5 trước khi thêm test và 6/6 sau đó. Starlette báo cảnh báo deprecation về httpx.

### Docker build sau khi test đạt

Trên máy phát triển có Docker hoặc build runner, chạy từ repo root:

```bash
docker build -t vn-news-ingestion:v2-step1 services/ingestion-api
docker image inspect vn-news-ingestion:v2-step1 --format '{{.Id}} {{.Architecture}}'
```

[Dockerfile](../services/ingestion-api/Dockerfile) cài dependencies trên Python 3.12 slim, copy `src/` và chạy Uvicorn cổng 8000 với UID 65532. Chọn kiến trúc phù hợp host staging, ghi commit và image ID. Lượt này chưa chạy build.

### Staging Deployment → Integration Test → E2E Test

1. **Staging deployment.** Chạy image trên Docker host staging đã được cấp. [Compose staging](../infrastructure/docker/compose.staging.yaml) dùng service `ingestion-v2`, cổng host loopback 18000 và volume riêng ghi được bởi UID 65532. Cấp `OUTBOX_DB=/state/v2/outbox.sqlite3`, `KAFKA_BOOTSTRAP` và `KAFKA_TOPIC`. Broker và advertised listeners phải truy cập được từ container, topic V2 phải tồn tại và có quyền produce/consume cho các bên tương ứng. Cấu hình hiện tại không cấp SASL/TLS cho producer. Dùng listener staging tương thích. Adapter vẫn cần khởi tạo S3 client, nên cấp các biến `MINIO_ENDPOINT`, `MINIO_BUCKET`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` staging theo [.env.example](../.env.example). Luồng POST này không gọi PUT vào MinIO.
2. **Integration.** Từ host staging, POST bài giả có ID duy nhất tới `http://127.0.0.1:18000/articles`. Dùng consumer quan sát riêng trên topic V2 để ghi key, event ID, payload, partition và offset. Đạt khi POST trả 202, consumer đọc đúng UPSERT và SQLite đánh dấu event đã gửi. Thử lỗi broker có kiểm soát. Đạt khi API trả 503 với pending ID, sau khi broker phục hồi retry cùng volume qua `python -m src.adapters` trong môi trường ingestion và consumer thấy cùng event ID. Health chỉ báo tiến trình sống.
3. **E2E.** Cần thêm Spark driver/worker V2, Kafka source, Iceberg table/catalog, checkpoint và Trino/Query API staging. Dùng cùng ID từ POST, theo dõi batch/snapshot rồi poll `GET /articles?article_id=<id>&limit=1`. Đạt khi Query API trả đúng ID và title sau commit. [Runbook staging](operations.md) mô tả các tài nguyên cần cấp. Smoke ghi hiện có đi qua `/upload-files`, nên dùng POST trực tiếp cho bài nghiệm thu này.

Lượt này xác nhận Code → Unit Test. Docker build, staging deployment, Kafka thật và E2E chưa chạy. V1 và provisioning nằm ngoài phạm vi.
