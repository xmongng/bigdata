from datetime import datetime, timezone
import json
import os
from pathlib import Path
from time import perf_counter
from urllib.request import Request, urlopen

from .config import Settings
from .ingestion import bronze_reader
from .iceberg_writer import merge
from .transformations import prepare_batch


def notify_buffer_synced(sync_url: str, article_ids: list[str]) -> None:
    if not sync_url or not article_ids:
        return
    body = json.dumps({"article_ids": article_ids}).encode("utf-8")
    req = Request(sync_url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urlopen(req, timeout=3) as resp:
            resp.read()
    except Exception as exc:
        print(f"BUFFER_SYNC_WARN url={sync_url} err={type(exc).__name__}: {exc}", flush=True)


def write_audit_record(log_path: str, record: dict) -> None:
    if not log_path:
        return
    path = Path(log_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False) + "\n")


def main():
    import boto3
    from botocore.config import Config
    from pyspark.sql import SparkSession

    settings = Settings.load()
    uri = os.environ["POLARIS_URI"].rstrip("/")
    prefix = f"spark.sql.catalog.{settings.catalog}."
    builder = (
        SparkSession.builder
        .appName("vn-news-streaming")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.serializer", os.environ.get("SPARK_SERIALIZER", "org.apache.spark.serializer.KryoSerializer"))
        .config("spark.redaction.regex", "(?i)secret|password|token|credential|access[.-]key")
        .config("spark.ui.port", os.environ.get("SPARK_UI_PORT", "4040"))
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", settings.event_log_dir)
        .config("spark.eventLog.rolling.enabled", "true")
        .config("spark.eventLog.rolling.maxFileSize", os.environ.get("SPARK_EVENT_LOG_MAX_SIZE", "64m"))
    )
    options = {
        "type": "rest", "uri": uri, "oauth2-server-uri": uri + "/v1/oauth/tokens",
        "warehouse": settings.warehouse, "scope": "PRINCIPAL_ROLE:ALL",
        "header.Polaris-Realm": "POLARIS", "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "credential": os.environ["POLARIS_CLIENT_ID"] + ":" + os.environ["POLARIS_CLIENT_SECRET"],
        "s3.endpoint": os.environ["MINIO_ENDPOINT"], "s3.path-style-access": "true",
        "s3.access-key-id": os.environ["MINIO_ACCESS_KEY"],
        "s3.secret-access-key": os.environ["MINIO_SECRET_KEY"], "client.region": "us-east-1",
    }
    builder.config(prefix.rstrip("."), "org.apache.iceberg.spark.SparkCatalog")
    for name, value in options.items():
        builder.config(prefix + name, value)
    spark = builder.getOrCreate()
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(connect_timeout=3, read_timeout=10, retries={"total_max_attempts": 2}),
    )
    read = bronze_reader(s3, settings.bucket)
    sync_url = os.environ.get("INGESTION_SYNC_URL", "").strip()

    def process(batch, batch_id):
        started = perf_counter()
        ordered = batch.selectExpr("CAST(value AS STRING) AS raw", "partition", "offset").orderBy("partition", "offset")
        try:
            rows = prepare_batch((row.raw for row in ordered.toLocalIterator()), read)
            merge(spark, settings.table, rows, batch_id)
            notify_buffer_synced(sync_url, [row[0] for row in rows])
        except Exception as exc:
            duration_ms = round((perf_counter() - started) * 1000, 1)
            write_audit_record(settings.audit_log_path, {
                "ts": datetime.now(timezone.utc).isoformat(),
                "batch_id": batch_id,
                "status": "FAILED",
                "duration_ms": duration_ms,
                "error": f"{type(exc).__name__}: {exc}",
            })
            print(f"BATCH_FAILED batch={batch_id} duration_ms={duration_ms}; checkpoint retained", flush=True)
            raise
        duration_ms = round((perf_counter() - started) * 1000, 1)
        if rows:
            write_audit_record(settings.audit_log_path, {
                "ts": datetime.now(timezone.utc).isoformat(),
                "batch_id": batch_id,
                "status": "OK",
                "unique_ids": len(rows),
                "duration_ms": duration_ms,
            })
        print(f"BATCH_OK batch={batch_id} unique_ids={len(rows)} duration_ms={duration_ms}", flush=True)

    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
        .option("subscribe", settings.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", int(os.environ.get("SPARK_MAX_OFFSETS_PER_TRIGGER", "20")))
        .load()
    )
    query = (
        stream.writeStream.foreachBatch(process)
        .option("checkpointLocation", settings.checkpoint)
        .trigger(processingTime=os.environ.get("SPARK_TRIGGER_INTERVAL", "5 seconds"))
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
