from dataclasses import dataclass
import os


@dataclass(frozen=True)
class Settings:
    endpoint: str
    bucket: str
    bootstrap: str
    topic: str
    outbox: str

    @classmethod
    def load(cls):
        bucket = os.environ["MINIO_BUCKET"].strip()
        topic = os.environ["KAFKA_TOPIC"].strip()
        if not bucket or not topic:
            raise ValueError("MINIO_BUCKET and KAFKA_TOPIC must be set")
        outbox_target = (
            os.environ.get("DATABASE_URL", "").strip()
            or os.environ.get("OUTBOX_DB", "/state/outbox/outbox.sqlite3").strip()
        )
        return cls(
            os.environ["MINIO_ENDPOINT"],
            bucket,
            os.environ["KAFKA_BOOTSTRAP"],
            topic,
            outbox_target,
        )
