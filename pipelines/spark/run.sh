#!/usr/bin/env bash
set -euo pipefail
jar_names=(
  org.apache.spark_spark-sql-kafka-0-10_2.12-3.5.7.jar
  org.apache.spark_spark-token-provider-kafka-0-10_2.12-3.5.7.jar
  org.apache.kafka_kafka-clients-3.4.1.jar
  org.apache.commons_commons-pool2-2.11.1.jar
  org.apache.iceberg_iceberg-spark-runtime-3.5_2.12-1.10.1.jar
  org.apache.iceberg_iceberg-aws-bundle-1.10.1.jar
)
paths=()
for name in "${jar_names[@]}"; do
  test -s "/opt/local-jars/$name" || { printf 'Missing offline JAR %s\n' "$name" >&2; exit 2; }
  paths+=("/opt/local-jars/$name")
done
jars=$(IFS=,; printf '%s' "${paths[*]}")
mkdir -p /state/spark-events /state/spark-logs
exec /opt/spark/bin/spark-submit \
  --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
  --deploy-mode client \
  --driver-memory "${SPARK_DRIVER_MEMORY:-1536m}" \
  --executor-memory "${SPARK_EXECUTOR_MEMORY:-3g}" \
  --executor-cores "${SPARK_EXECUTOR_CORES:-4}" \
  --total-executor-cores "${SPARK_TOTAL_EXECUTOR_CORES:-4}" \
  --conf "spark.driver.host=${SPARK_DRIVER_HOST:-spark-streaming}" \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf "spark.sql.shuffle.partitions=${SPARK_SHUFFLE_PARTITIONS:-8}" \
  --conf "spark.serializer=${SPARK_SERIALIZER:-org.apache.spark.serializer.KryoSerializer}" \
  --conf "spark.ui.port=${SPARK_UI_PORT:-4040}" \
  --conf spark.eventLog.enabled=true \
  --conf "spark.eventLog.dir=${SPARK_EVENT_LOG_DIR:-file:///state/spark-events}" \
  --conf spark.eventLog.rolling.enabled=true \
  --conf "spark.eventLog.rolling.maxFileSize=${SPARK_EVENT_LOG_MAX_SIZE:-64m}" \
  --jars "$jars" /app/src/submit.py
