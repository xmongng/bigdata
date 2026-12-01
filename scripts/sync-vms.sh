#!/usr/bin/env bash
# Sync unified bigdata codebase to VM1 and VM2 without touching .env files, checkpoints, or logs.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VM1="${VM1_SSH:-hduser@192.168.1.195}"
VM2="${VM2_SSH:-hduser@192.168.1.197}"
REMOTE_DIR="${REMOTE_DIR:-bigdata}"

DRY_RUN=()
TARGET="all"
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN+=(--dry-run) ;;
    vm1|vm2|all) TARGET="$arg" ;;
    *) echo "Usage: bash scripts/sync-vms.sh [vm1|vm2|all] [--dry-run]" >&2; exit 2 ;;
  esac
done

sync_host() {
  local host="$1"
  printf '==> Syncing to %s:~/%s %s\n' "$host" "$REMOTE_DIR" "${DRY_RUN[*]:-}"
  rsync -avz --delete "${DRY_RUN[@]}" \
    --exclude '.git/' \
    --exclude '.env' \
    --exclude '.env.*' \
    --exclude 'data/' \
    --exclude '__pycache__/' \
    --exclude '*.pyc' \
    --exclude '*.sqlite*' \
    --exclude '*.log' \
    "$ROOT/" "$host:$REMOTE_DIR/"
}

if [[ "$TARGET" == "all" || "$TARGET" == "vm1" ]]; then
  sync_host "$VM1"
fi
if [[ "$TARGET" == "all" || "$TARGET" == "vm2" ]]; then
  sync_host "$VM2"
fi
