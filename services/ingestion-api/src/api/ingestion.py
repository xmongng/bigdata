from datetime import datetime, timezone
import json
from pathlib import PurePosixPath
from uuid import uuid4

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile

from ..dependencies import get_outbox
from ..outbox import compute_content_hash
from ..schemas.articles import Article, BufferSyncRequest

router = APIRouter()
MAX_FILE_BYTES = 10 * 1024 * 1024
MAX_REQUEST_BYTES = 50 * 1024 * 1024


def article_key(value: str) -> str:
    value = value.strip()
    if not value or len(value) > 256:
        raise HTTPException(422, "Invalid article_id")
    return value


def deliver(outbox, items) -> None:
    ids = [event["event_id"] for _, event, _ in items]
    try:
        outbox.add(items)
    except Exception:
        raise HTTPException(503, "Could not persist events") from None
    for event_id in ids:
        try:
            outbox.deliver(event_id)
        except Exception:
            raise HTTPException(503, {"message": "Delivery pending", "event_ids": ids}) from None


def mutate(outbox, op: str, article_id: str, article: Article | None = None):
    event = {"event_id": uuid4().hex, "op": op}
    if article is None:
        event["article_id"] = article_id
        buffer_row = (article_id, "", "", "", "", "", None, True)
    else:
        payload = {**article.model_dump(), "article_id": article_id}
        event["article"] = payload
        buffer_row = (
            article_id,
            payload["title"].strip(),
            payload["source"].strip(),
            payload["category"].strip(),
            payload["clean_content"].strip(),
            payload["published_at"].strip(),
            compute_content_hash(payload["title"], payload["clean_content"]),
            False,
        )
    outbox.upsert_buffer([buffer_row])
    deliver(outbox, [(article_id, event, None)])
    return {"status": "accepted", "op": op, "article_id": article_id}


@router.post("/upload-files", status_code=202)
def upload(files: list[UploadFile] = File(...), folder_id: str = Form(""), outbox=Depends(get_outbox)):
    if len(files) > 10:
        raise HTTPException(413, "Maximum 10 files per request")
    try:
        folder_path = outbox.folder_path(folder_id)
    except KeyError:
        raise HTTPException(404, "Folder not found") from None
    results, items, metadata, buffer_rows = [], [], [], {}
    total = 0
    for file in files:
        filename = PurePosixPath((file.filename or "input.json").replace(chr(92), "/")).name
        if not filename.lower().endswith(".json"):
            raise HTTPException(400, "Only JSON files are accepted")
        content = file.file.read(MAX_FILE_BYTES + 1)
        total += len(content)
        if len(content) > MAX_FILE_BYTES or total > MAX_REQUEST_BYTES:
            raise HTTPException(413, "Upload byte limit exceeded")
        try:
            payload = json.loads(content.decode("utf-8-sig"))
            rows = payload.get("articles", [payload]) if isinstance(payload, dict) else payload
            if not isinstance(rows, list) or not rows:
                raise ValueError
            for row in rows:
                if not isinstance(row, dict) or not isinstance(row.get("article_id"), str):
                    raise ValueError
                aid = article_key(row["article_id"])
                title = "" if row.get("title") is None else str(row["title"]).strip()
                source = "" if row.get("source") is None else str(row["source"]).strip()
                category = "" if row.get("category") is None else str(row["category"]).strip()
                clean_content = "" if row.get("clean_content") is None else str(row["clean_content"]).strip()
                published_at = "" if row.get("published_at") is None else str(row["published_at"]).strip()
                buffer_rows[aid] = (
                    aid, title, source, category, clean_content, published_at,
                    compute_content_hash(title, clean_content), False,
                )
        except (ValueError, UnicodeError):
            raise HTTPException(422, "Invalid article JSON") from None
        file_id = uuid4().hex
        key = "bronze_raw/" + "/".join([part["id"] for part in folder_path] + [file_id + ".json"])
        event = {
            "event_id": uuid4().hex, "op": "INGEST_FILE", "file_id": file_id,
            "s3_key": key, "filename": filename, "received_at": datetime.now(timezone.utc).isoformat(),
        }
        items.append((file_id, event, content))
        metadata.append((file_id, folder_id, filename, len(content), key))
        results.append({"file": filename, "file_id": file_id, "s3_key": key, "status": "queued"})
    outbox.upsert_buffer(list(buffer_rows.values()))
    deliver(outbox, items)
    for file_id, destination, filename, size, key in metadata:
        outbox.add_file(file_id, destination, filename, size, key, datetime.now(timezone.utc).isoformat())
    return {"status": "accepted", "files": results}


@router.post("/api/buffer/mark-synced")
def mark_buffer_synced(body: BufferSyncRequest, outbox=Depends(get_outbox)):
    updated = outbox.mark_buffer_synced(body.article_ids)
    return {"status": "ok", "updated": updated}


@router.post("/articles", status_code=202)
def create(article: Article, outbox=Depends(get_outbox)):
    return mutate(outbox, "UPSERT", article_key(article.article_id), article)


@router.put("/articles/{article_id}", status_code=202)
def update(article_id: str, article: Article, outbox=Depends(get_outbox)):
    return mutate(outbox, "UPSERT", article_key(article_id), article)


@router.delete("/articles/{article_id}", status_code=202)
def delete(article_id: str, outbox=Depends(get_outbox)):
    return mutate(outbox, "DELETE", article_key(article_id))
