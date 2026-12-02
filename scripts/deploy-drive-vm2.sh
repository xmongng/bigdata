#!/usr/bin/env bash
# Chạy script này ngay trên VM2 trong thư mục ~/bigdata.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${VM2_APPS_ENV_FILE:-/home/hduser/.env.vm2-apps}"
COMPOSE="$ROOT/infrastructure/docker/compose.vm2-apps.yaml"

if [[ ! -f "$ENV_FILE" ]]; then
  printf 'Không tìm thấy file cấu hình: %s\n' "$ENV_FILE" >&2
  exit 1
fi

# Biến shell có độ ưu tiên cao hơn --env-file khi Compose nội suy cổng.
# Không sửa file .env đang chứa secret của người dùng.
export VM2_APPS_ENV_FILE="$ENV_FILE"
export VM2_BIND_IP="0.0.0.0"

docker compose --env-file "$ENV_FILE" -f "$COMPOSE" build ingestion-api
docker compose --env-file "$ENV_FILE" -f "$COMPOSE" up -d --no-deps ingestion-api

PORT="$(sed -n 's/^INGESTION_API_PORT=//p' "$ENV_FILE" | tail -n 1)"
PORT="${PORT:-8000}"
for _ in {1..30}; do
  if curl -fsS "http://127.0.0.1:${PORT}/health" >/dev/null; then
    VM_IP="$(hostname -I | awk '{print $1}')"
    printf 'Web Drive đã chạy:\n  Trên VM2: http://127.0.0.1:%s/drive\n  Từ máy LAN: http://%s:%s/drive\n' "$PORT" "$VM_IP" "$PORT"
    exit 0
  fi
  sleep 2
done

docker compose --env-file "$ENV_FILE" -f "$COMPOSE" logs --tail 100 ingestion-api >&2
printf 'ingestion-api chưa healthy sau 60 giây.\n' >&2
exit 1
