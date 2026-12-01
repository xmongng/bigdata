#!/usr/bin/env bash
set -euo pipefail
VM1="${VM1_SSH:-hduser@192.168.1.195}"
VM2="${VM2_SSH:-hduser@192.168.1.197}"
case "${1:-}:${2:-}" in
  vm1:status) ssh "$VM1" 'docker ps -a --format "table {{.Names}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}"' ;;
  vm2:status) ssh "$VM2" 'docker ps -a --format "table {{.Names}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}"' ;;
  *) echo 'Usage: bash scripts/ops.sh vm1|vm2 status' >&2; exit 2 ;;
esac
