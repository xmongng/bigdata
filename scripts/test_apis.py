from contextlib import closing
import importlib.util
from pathlib import Path
import os
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch

import smoke_test

from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]


def load(name, service):
    src = ROOT / "services" / service / "src"
    package = types.ModuleType(name)
    package.__path__ = [str(src)]
    sys.modules[name] = package
    spec = importlib.util.spec_from_file_location(name + ".main", src / "main.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ingest = load("ingestion_api", "ingestion-api")
query = load("query_api", "query-api")
from ingestion_api.outbox import Outbox, _is_postgres
from ingestion_api.settings import Settings


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store, self.publish, self.reader, self.remover = Mock(), Mock(), Mock(), Mock()
        self.reader.return_value = b'{"article_id":"story"}'
        self.outbox = Outbox(Path(self.temp.name) / "outbox.sqlite", self.store, self.publish,
                             self.reader, self.remover)
        ingest.app.dependency_overrides[ingest.get_outbox] = lambda: self.outbox
        self.addCleanup(ingest.app.dependency_overrides.clear)
        self.client = TestClient(ingest.app)

    def test_multi_upload_and_validation(self):
        files = [("files", ("a.json", b'{"article_id":"a"}')),
                 ("files", ("b.json", b'{"articles":[{"article_id":"b"}]}'))]
        response = self.client.post("/upload-files", files=files)
        self.assertEqual(response.status_code, 202)
        self.assertEqual(len(response.json()["files"]), 2)
        self.assertEqual(self.store.call_count, 2)
        self.assertEqual(self.publish.call_count, 2)
        self.assertEqual(self.client.post("/upload-files", files=files + [
            ("files", ("bad.json", b"{}"))]).status_code, 422)
        self.assertEqual(self.store.call_count, 2)

    def test_drive_folders_and_upload_destination(self):
        self.assertEqual(self.client.get("/", follow_redirects=False).headers["location"], "/drive")
        self.assertEqual(self.client.get("/drive").status_code, 200)
        self.assertEqual(self.client.get("/drive/drive.js").status_code, 200)
        root = self.client.get("/api/drive")
        self.assertEqual(root.status_code, 200)
        self.assertEqual(root.json()["path"], [])
        created = self.client.post("/api/drive/folders", json={"name": "Công nghệ"})
        self.assertEqual(created.status_code, 201)
        folder_id = created.json()["id"]
        nested = self.client.post("/api/drive/folders", json={"name": "Tháng 12", "parent_id": folder_id})
        self.assertEqual(nested.status_code, 201)
        leaf_id = nested.json()["id"]
        self.assertEqual(self.client.post("/api/drive/folders", json={"name": "Công nghệ"}).status_code, 409)
        self.assertEqual(self.client.get("/api/drive", params={"folder_id": "missing"}).status_code, 404)
        response = self.client.post("/upload-files", data={"folder_id": leaf_id},
                                    files={"files": ("story.json", b'{"article_id":"story"}')})
        self.assertEqual(response.status_code, 202)
        listing = self.client.get("/api/drive", params={"folder_id": leaf_id}).json()
        self.assertEqual([item["name"] for item in listing["path"]], ["Công nghệ", "Tháng 12"])
        self.assertEqual(listing["files"][0]["name"], "story.json")
        self.assertEqual(listing["files"][0]["size"], len(b'{"article_id":"story"}'))
        self.assertEqual(listing["files"][0]["s3_key"], response.json()["files"][0]["s3_key"])
        self.assertIn(folder_id + "/" + leaf_id + "/", listing["files"][0]["s3_key"])
        file_id = listing["files"][0]["id"]
        download = self.client.get(f"/api/drive/files/{file_id}/download")
        self.assertEqual(download.status_code, 200)
        self.assertEqual(download.content, b'{"article_id":"story"}')
        self.assertIn("story.json", download.headers["content-disposition"])
        self.assertEqual(self.client.put(f"/api/drive/files/{file_id}",
                         json={"name": "renamed.txt"}).status_code, 422)
        renamed = self.client.put(f"/api/drive/files/{file_id}", json={"name": "bài-mới.json"})
        self.assertEqual(renamed.status_code, 200)
        self.assertEqual(renamed.json()["name"], "bài-mới.json")
        deleted = self.client.delete(f"/api/drive/files/{file_id}")
        self.assertEqual(deleted.status_code, 200)
        self.remover.assert_called_once_with(listing["files"][0]["s3_key"])
        self.assertEqual(self.client.get("/api/drive", params={"folder_id": leaf_id}).json()["files"], [])
        self.assertEqual(self.client.get(f"/api/drive/files/{file_id}/download").status_code, 404)
        self.assertEqual(self.client.post("/upload-files", data={"folder_id": "missing"},
                         files={"files": ("bad.json", b'{"article_id":"bad"}')}).status_code, 404)

    def test_outbox_retries_using_same_bronze_key(self):
        self.publish.side_effect = RuntimeError("unavailable")
        response = self.client.post("/upload-files", files={"files": ("a.json", b'{"article_id":"a"}')})
        self.assertEqual(response.status_code, 503)
        event_id = response.json()["detail"]["event_ids"][0]
        self.assertEqual(self.outbox.pending_ids(), [event_id])
        self.publish.side_effect = None
        self.outbox.deliver(event_id)
        self.outbox.deliver(event_id)
        self.assertEqual(self.store.call_count, 1)
        self.assertEqual(self.publish.call_count, 2)
        self.assertEqual(self.outbox.pending_ids(), [])

    def test_crud_and_query_contract(self):
        data = {"article_id": "source", "title": "A"}
        self.assertEqual(self.client.post("/articles", json=data).status_code, 202)
        self.assertEqual(self.client.put("/articles/target", json=data).json()["article_id"], "target")
        self.assertEqual(self.client.delete("/articles/target").json()["op"], "DELETE")
        self.assertEqual(self.publish.call_args.args[0], "target")
        conn = Mock()
        conn.cursor.return_value.fetchall.return_value = [("target", "A", "N", "tin")]
        query.app.dependency_overrides[query.connection_factory] = lambda: lambda: conn
        self.addCleanup(query.app.dependency_overrides.clear)
        reader = TestClient(query.app)
        self.assertEqual(reader.get("/articles").json()["count"], 1)
        self.assertEqual(reader.get("/articles?limit=101").status_code, 422)
        conn.close.assert_called_once()
        conn.cursor.return_value.close.assert_called_once()

    def test_query_article_id_is_bound_as_a_parameter(self):
        conn = Mock()
        conn.cursor.return_value.fetchall.return_value = []
        query.app.dependency_overrides[query.connection_factory] = lambda: lambda: conn
        self.addCleanup(query.app.dependency_overrides.clear)
        reader = TestClient(query.app)
        article_id = "article'with-quote"
        response = reader.get("/articles", params={"article_id": article_id, "limit": 1})
        self.assertEqual(response.json(), {"count": 0, "articles": []})
        statement, parameters = conn.cursor.return_value.execute.call_args.args
        self.assertIn("WHERE NOT is_deleted AND article_id = ?", statement)
        self.assertNotIn(article_id, statement)
        self.assertEqual(parameters, (article_id,))

    def test_settings_prefers_postgres_database_url(self):
        env = {
            "MINIO_ENDPOINT": "http://192.168.1.195:9000",
            "MINIO_BUCKET": "vn-news-lake",
            "KAFKA_BOOTSTRAP": "192.168.1.195:9092",
            "KAFKA_TOPIC": "vn-news-events",
            "DATABASE_URL": "postgresql://polaris@192.168.1.195:5432/polaris",
        }
        with patch.dict(os.environ, env, clear=True):
            cfg = Settings.load()
            self.assertTrue(_is_postgres(cfg.outbox))
            self.assertEqual(cfg.outbox, env["DATABASE_URL"])

    def test_buffer_upsert_and_mark_synced(self):
        resp = self.client.post("/articles", json={"article_id": "buf-1", "title": "Tin mới", "clean_content": "Nội dung"})
        self.assertEqual(resp.status_code, 202)
        with closing(self.outbox.connect()) as conn:
            row = conn.execute(
                "SELECT article_id, title, synced_to_iceberg FROM article_buffer WHERE article_id='buf-1'"
            ).fetchone()
        self.assertEqual(row, ("buf-1", "Tin mới", 0))
        synced = self.client.post("/api/buffer/mark-synced", json={"article_ids": ["buf-1"]})
        self.assertEqual(synced.status_code, 200)
        self.assertEqual(synced.json()["updated"], 1)
        with closing(self.outbox.connect()) as conn:
            flag = conn.execute(
                "SELECT synced_to_iceberg FROM article_buffer WHERE article_id='buf-1'"
            ).fetchone()[0]
        self.assertEqual(flag, 1)


class SmokeTests(unittest.TestCase):
    def test_write_smoke_uses_exact_lookup_even_when_first_page_is_full(self):
        def respond(url, data=None, headers=None):
            if url.endswith("/health"):
                return 200, {}
            if url.endswith("?limit=100"):
                return 200, {"count": 100}
            if url.endswith("/upload-files"):
                return 202, {"status": "accepted"}
            self.assertTrue(url.endswith("/articles?article_id=000-smoke-test-id&limit=1"))
            return 200, {"articles": [{"article_id": "000-smoke-test-id", "title": "Smoke test"}]}

        with patch.object(sys, "argv", ["smoke_test.py", "--write"]), \
                patch.object(smoke_test, "request", side_effect=respond), \
                patch.object(smoke_test, "uuid4", return_value=types.SimpleNamespace(hex="test-id")), \
                patch("builtins.print") as output:
            smoke_test.main()
        self.assertEqual(output.call_args.args[0], "E2E_OK")


if __name__ == "__main__":
    unittest.main()
