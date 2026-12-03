import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from src.config import Settings
from src.iceberg_writer import merge
from src.main import write_audit_record
from src.transformations import prepare_batch
from src.validation import article_rows


def event(operation, **fields):
    return json.dumps({"op": operation, **fields})


class BatchTests(unittest.TestCase):
    def test_bronze_shapes_and_bom(self):
        row = {"article_id": " Tiếng Việt "}
        for payload in (row, [row], {"articles": [row]}):
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8-sig")
            self.assertEqual(article_rows(raw), [row])

    def test_latest_input_per_id_and_tombstone(self):
        events = [event("INGEST_FILE", s3_key="a"), event("UPSERT", article={"article_id": "a", "title": "B"}),
                  event("DELETE", article_id="a")]
        read = lambda _: [{"article_id": " a ", "title": " A "}, {"article_id": "b"}]
        first = prepare_batch(events, read)
        self.assertEqual(first, prepare_batch(events, read))
        self.assertEqual(len(first), 2)
        self.assertEqual(first[0], ("a", "", "", "", "", "", None, True))

    def test_duplicate_content_different_ids_skipped_in_batch(self):
        events = [
            event("UPSERT", article={"article_id": "id-1", "title": "Tin  Nóng", "clean_content": "Nội dung A"}),
            event("UPSERT", article={"article_id": "id-2", "title": "tin nóng", "clean_content": "nội   dung a"}),
        ]
        rows = prepare_batch(events, Mock())
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][0], "id-1")
        self.assertIsNotNone(rows[0][6])

    def test_bad_input_fails_batch(self):
        for value in (None, " ", 123):
            with self.assertRaises(ValueError):
                prepare_batch([event("DELETE", article_id=value)], Mock())

    def test_single_merge_and_batch_revision_guard(self):
        spark = Mock()
        merge(spark, "lake.news_db.articles", [("x", "", "", "", "", "", None, True)], 32)
        self.assertEqual(spark.sql.call_count, 2)
        self.assertIn("lakehouse_deduped", spark.sql.call_args_list[0].args[0])
        self.assertIn("changes._batch_id > target._batch_id", spark.sql.call_args_list[1].args[0])
        self.assertEqual(spark.catalog.dropTempView.call_count, 2)

    def test_settings_load_and_audit_log_writer(self):
        env = {
            "MINIO_BUCKET": "vn-news-lake",
            "KAFKA_TOPIC": "vn-news-events",
            "POLARIS_WAREHOUSE": "news_lake",
            "SPARK_CHECKPOINT": "file:///state/spark/checkpoint",
        }
        with patch.dict(os.environ, env, clear=True):
            cfg = Settings.load()
            self.assertEqual(cfg.table, "lake.news_db.articles")
            self.assertEqual(cfg.event_log_dir, "file:///state/spark-events")
        with tempfile.TemporaryDirectory() as tmp:
            log_file = Path(tmp) / "logs" / "audit.jsonl"
            write_audit_record(str(log_file), {"batch_id": 1, "status": "OK", "unique_ids": 3})
            lines = log_file.read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(len(lines), 1)
            self.assertEqual(json.loads(lines[0])["batch_id"], 1)
