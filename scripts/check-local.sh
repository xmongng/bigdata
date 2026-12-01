#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
node scripts/scan-secrets.mjs
for file in scripts/*.sh infrastructure/kafka/*.sh pipelines/spark/run.sh; do
  bash -n "$file"
done
export VM1_BIND_IP=192.168.1.195
export MINIO_ROOT_USER=validation-only
export MINIO_ROOT_PASSWORD=validation-only
export POSTGRES_PASSWORD=validation-only
export POLARIS_ADMIN_SECRET=validation-only
export VM2_APPS_ENV_FILE="$(pwd)/configs/vm2-apps.env.example"
export VM2_SPARK_ENV_FILE="$(pwd)/configs/vm2-spark.env.example"
export SPARK_JARS_DIR="$(pwd)/pipelines/spark"
for name in vm1 vm2-apps vm2-spark; do
  docker compose -f "infrastructure/docker/compose.$name.yaml" config --quiet
done
