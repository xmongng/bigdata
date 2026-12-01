#!/usr/bin/env bash
set -euo pipefail

if [[ $# -eq 0 ]]; then
  printf 'Usage: bash scripts/sample-v1-resources.sh <container> [container...]\n' >&2
  exit 2
fi

while true; do
  stats=$(docker stats --no-stream --format '{{json .}}' "$@")
  utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  while IFS= read -r row; do
    printf '{"utc":"%s","stats":%s}\n' "$utc" "$row"
  done <<< "$stats"
  sleep 2
done
