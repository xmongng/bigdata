# Quy trình Thực hành Từng Bước (MacBook → Dev → Nghiệm thu → Production)

> **Mục tiêu tài liệu:** Đây là **quy trình thao tác theo đúng thứ tự** mỗi khi bạn sửa code hoặc cấu hình, test trên máy cá nhân, chạy kiểm chứng trên môi trường **Dev** (bằng Docker Compose hoặc `screen`), và chỉ đưa lên **Production** sau khi mọi bước đều đạt. Để tra cứu cổng, file cấu hình và bản đồ tài nguyên, xem [DEV_AND_OPERATIONS_GUIDE.md](DEV_AND_OPERATIONS_GUIDE.md).

---

## Bước 1 — Trên MacBook: Sửa code & Chạy kiểm tra cục bộ

Mọi thay đổi code/cấu hình bắt đầu từ MacBook trước khi đẩy lên VM.

1. **Chuẩn bị môi trường Python test (chỉ làm 1 lần nếu chưa có `.venv`):**
   ```bash
   cd ~/bigdata/vietnamese-news-lakehouse
   python3 -m venv .venv
   .venv/bin/python -m pip install -r requirements-test.txt
   ```

2. **Chạy đủ 4 bài kiểm tra local sau khi sửa code:**
   ```bash
   cd ~/bigdata/vietnamese-news-lakehouse

   # 1. Quét bí mật / password bị lộ trong code
   node scripts/scan-secrets.mjs

   # 2. Unit test cho Ingestion API, Outbox (PostgreSQL/SQLite) và Query API
   .venv/bin/python -B scripts/test_apis.py

   # 3. Unit test cho Spark ETL (validation, dedup content_hash, MERGE)
   (cd pipelines/spark && ../../.venv/bin/python -B -m unittest discover -s tests -v)

   # 4. Kiểm tra syntax shell và toàn bộ Docker Compose
   bash scripts/check-local.sh
   ```

> **Điều kiện qua bước 1:** Cả 4 lệnh đều pass, không có lỗi syntax hoặc test fail.

---

## Bước 2 — Từ MacBook: Đẩy code mới sang thư mục Dev trên VM2

Đồng bộ code từ MacBook sang `/home/hduser/bigdata-dev` trên VM2 (**không** đụng vào `/home/hduser/bigdata` của Production):

```bash
cd ~/bigdata/vietnamese-news-lakehouse
rsync -az --exclude '.git' --exclude '.venv' --exclude '__pycache__' --exclude '*.sqlite3' \
  ./ hduser@192.168.1.197:/home/hduser/bigdata-dev/
```

---

## Bước 3 — Trên VM2 (`ssh hduser@192.168.1.197`): Khởi chạy Môi trường Dev

Tùy bạn đang sửa phần nào, chọn **Cách 3A** (chạy trọn bộ Docker Dev) hoặc **Cách 3B** (chạy API bằng `uvicorn` trong `screen` để debug nhanh).

### Cách 3A: Chạy trọn bộ Dev bằng Docker Compose (chuẩn E2E)
Dùng khi bạn sửa Spark, Trino, Dockerfile, hoặc cần test luồng hoàn chỉnh từ đầu đến cuối:

```bash
cd /home/hduser/bigdata-dev

# 1. Bật (hoặc build lại nếu sửa Dockerfile/requirements) cụm Spark Dev
docker compose --env-file /home/hduser/.env.vm2-spark-dev \
  -f infrastructure/docker/compose.vm2-spark.dev.yaml up -d --build

# 2. Bật (hoặc build lại) Trino Dev, Ingestion API Dev, Query API Dev
docker compose --env-file /home/hduser/.env.vm2-apps-dev \
  -f infrastructure/docker/compose.vm2-apps.dev.yaml up -d --build

# 3. Theo dõi log Spark Dev trong screen (thoát giữ chạy ngầm: Ctrl + A rồi D)
screen -r dev-spark-logs
```

### Cách 3B: Chạy trực tiếp API bằng `uvicorn --reload` trong `screen` (khi sửa code API liên tục)
Dùng khi bạn muốn sửa file Python trong `services/ingestion-api/src/` hoặc `services/query-api/src/` và thấy code tự reload ngay mà không cần chờ Docker:

```bash
# 1. Tắt tạm container API Dev để nhường cổng 18000 / 18001 (Trino Dev vẫn giữ nguyên)
cd /home/hduser/bigdata-dev
docker compose --env-file /home/hduser/.env.vm2-apps-dev \
  -f infrastructure/docker/compose.vm2-apps.dev.yaml stop ingestion-api-dev query-api-dev

# 2. Mở phiên screen riêng cho Ingestion API Dev
screen -S dev-api

# 3. Nạp biến môi trường Dev và chạy uvicorn cổng 18000
set -a; source /home/hduser/.env.vm2-apps-dev; set +a
cd /home/hduser/bigdata-dev/services/ingestion-api
python3 -m uvicorn src.main:app --host 0.0.0.0 --port 18000 --reload
```
- Nhấn **`Ctrl + A`**, thả tay, rồi nhấn **`D`** để thoát ra ngoài mà API Dev vẫn chạy ngầm kể cả khi tắt MacBook.
- Khi muốn dừng `uvicorn` để chuyển lại về Docker: vào `screen -r dev-api`, nhấn `Ctrl + C`, gõ `exit`, rồi chạy lại `docker compose ... up -d` ở Cách 3A.

---

## Bước 4 — Trên VM2 (hoặc MacBook): Nghiệm thu End-to-End trên Dev

Chạy kiểm tra toàn bộ đường đi dữ liệu trên các cổng **Dev** (`18000`, `18001`, `18082`):

```bash
# 1. Kiểm tra API sống
curl -fsS http://192.168.1.197:18000/health
curl -fsS http://192.168.1.197:18001/health

# 2. Gửi 1 bài viết thử nghiệm vào Dev
curl -fsS -X POST http://192.168.1.197:18000/articles \
  -H "Content-Type: application/json" \
  -d '{"article_id":"dev-test-01","title":"Tin thử Dev","source":"dev","category":"test","clean_content":"Nội dung test luồng Dev","published_at":"2026-12-04T09:00:00Z"}'

# 3. Kiểm tra đọc tức thì qua Query API Dev (lúc này dữ liệu lấy từ Postgres Hot Buffer)
curl -fsS "http://192.168.1.197:18001/articles?article_id=dev-test-01"

# 4. Đợi ~6 giây rồi kiểm tra Spark Dev đã MERGE xuống bảng Iceberg Dev chưa
sleep 6
docker exec vnnews-apps-dev-trino-dev-1 trino --execute \
  "SELECT article_id, title, is_deleted, _batch_id FROM lake_dev.news_db_dev.articles WHERE article_id = 'dev-test-01';"

# 5. Kiểm tra audit log từng batch của Spark Dev
tail -n 10 /home/hduser/news-spark-dev/logs/streaming-audit.jsonl
```

**Kiểm tra trên trình duyệt từ MacBook:**
- Web Drive Dev: `http://192.168.1.197:18000/drive`
- Query API Dev Swagger: `http://192.168.1.197:18001/docs`
- Trino Dev UI: `http://192.168.1.197:18082`
- Spark Streaming Dev UI: `http://192.168.1.197:14040`

---

## Bước 5 — Đưa thay đổi lên GitHub & Production (Chỉ làm khi Dev đạt 100%)

1. **Trên MacBook — Commit & Push lên GitHub:**
   ```bash
   cd ~/bigdata/vietnamese-news-lakehouse
   git status -s
   git add <cac-file-da-sua>
   node scripts/scan-secrets.mjs --staged
   git diff --cached --check
   git commit -m "mo ta ngan gon thay doi"
   git push origin main
   ```

2. **Trên VM2 Production (`/home/hduser/bigdata`) — Chỉ thực hiện khi được xác nhận triển khai:**
   - Cập nhật code mới nhất vào `/home/hduser/bigdata`.
   - Đảm bảo file `pipelines/spark/run.sh` giữ chuẩn xuống dòng Unix (**LF**):
     ```bash
     sed -i 's/\r$//' /home/hduser/bigdata/pipelines/spark/run.sh
     ```
   - Chạy lại container cần cập nhật bằng `up -d --build <ten-service>` (tuyệt đối không dùng `down -v`).
   - Kiểm tra lại health Production:
     ```bash
     curl -fsS http://192.168.1.197:8000/health
     curl -fsS http://192.168.1.197:8001/health
     ```
