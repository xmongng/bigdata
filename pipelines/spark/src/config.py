import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    bucket: str
    topic: str
    warehouse: str
    checkpoint: str
    catalog: str = "lake"
    namespace: str = "news_db"
    table_name: str = "articles"
    event_log_dir: str = "file:///state/spark-events"
    audit_log_path: str = "/state/spark-logs/streaming-audit.jsonl"

    @property
    def table(self) -> str:
        return f"{self.catalog}.{self.namespace}.{self.table_name}"

    @classmethod
    def load(cls):
        values = cls(
            bucket=os.environ["MINIO_BUCKET"].strip(),
            topic=os.environ["KAFKA_TOPIC"].strip(),
            warehouse=os.environ["POLARIS_WAREHOUSE"].strip(),
            checkpoint=os.environ["SPARK_CHECKPOINT"].strip(),
            catalog=os.environ.get("ICEBERG_CATALOG", "lake").strip(),
            namespace=os.environ.get("ICEBERG_NAMESPACE", "news_db").strip(),
            table_name=os.environ.get("ICEBERG_TABLE", "articles").strip(),
            event_log_dir=os.environ.get("SPARK_EVENT_LOG_DIR", "file:///state/spark-events").strip(),
            audit_log_path=os.environ.get("SPARK_AUDIT_LOG_PATH", "/state/spark-logs/streaming-audit.jsonl").strip(),
        )
        if not values.bucket or not values.topic or not values.warehouse or not values.checkpoint:
            raise ValueError("MINIO_BUCKET, KAFKA_TOPIC, POLARIS_WAREHOUSE, and SPARK_CHECKPOINT must be set")
        if ".." in values.checkpoint.split("/"):
            raise ValueError("SPARK_CHECKPOINT must not contain parent path traversal")
        return values
