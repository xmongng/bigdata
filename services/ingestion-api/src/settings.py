from dataclasses import dataclass
from pathlib import Path
import os


@dataclass(frozen=True)
class Settings:
    endpoint: str
    bucket: str
    bootstrap: str
    topic: str
    outbox: Path

    @classmethod
    def load(cls):
        bucket = os.environ["MINIO_BUCKET"].strip()
        topic = os.environ["KAFKA_TOPIC"].strip()
        if not bucket or not topic:
            raise ValueError("MINIO_BUCKET and KAFKA_TOPIC must be set")
        return cls(
            os.environ["MINIO_ENDPOINT"],
            bucket,
            os.environ["KAFKA_BOOTSTRAP"],
            topic,
            Path(os.environ.get("OUTBOX_DB", "/state/outbox/outbox.sqlite3")),
        )
