from datetime import datetime, timezone
from functools import lru_cache
import json
from pathlib import Path, PurePosixPath
from urllib.parse import quote
from uuid import uuid4

from fastapi import Depends, FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, RedirectResponse, Response
from pydantic import BaseModel

from .adapters import create_outbox
from .outbox import DuplicateFolderError, compute_content_hash

app = FastAPI(title="Vietnamese News Lakehouse Ingestion API")
get_outbox = lru_cache(maxsize=1)(create_outbox)
MAX_FILE_BYTES = 10 * 1024 * 1024
MAX_REQUEST_BYTES = 50 * 1024 * 1024
WEB = Path(__file__).resolve().parents[1] / "web"


class Article(BaseModel):
    article_id: str
    title: str
    source: str = ""
    category: str = ""
    clean_content: str = ""
    published_at: str = ""


class FolderRequest(BaseModel):
    name: str
    parent_id: str = ""


class FileRenameRequest(BaseModel):
    name: str


class BufferSyncRequest(BaseModel):
    article_ids: list[str]


@app.get("/", include_in_schema=False)
def home():
    return RedirectResponse("/drive", status_code=307)


@app.get("/drive", include_in_schema=False)
def drive_page():
    return FileResponse(WEB / "index.html")


@app.get("/drive/{asset}", include_in_schema=False)
def drive_asset(asset: str):
    if asset not in {"drive.css", "drive.js"}:
        raise HTTPException(404)
    return FileResponse(WEB / asset)


@app.get("/api/drive")
def drive_list(folder_id: str = "", outbox=Depends(get_outbox)):
    try:
        return outbox.list_folder(folder_id)
    except KeyError:
        raise HTTPException(404, "Folder not found") from None


@app.post("/api/drive/folders", status_code=201)
def drive_create_folder(body: FolderRequest, outbox=Depends(get_outbox)):
    name = body.name.strip()
    if not name or len(name) > 120 or name in {".", ".."} or any(c in name for c in "/\\\x00"):
        raise HTTPException(422, "Invalid folder name")
    folder_id = uuid4().hex
    try:
        outbox.create_folder(folder_id, body.parent_id,
                             name, datetime.now(timezone.utc).isoformat())
    except KeyError:
        raise HTTPException(404, "Parent folder not found") from None
    except DuplicateFolderError:
        raise HTTPException(409, "Folder name already exists here") from None
    return {"id": folder_id, "name": name, "parent_id": body.parent_id}


def drive_filename(value):
    name = PurePosixPath(value.replace(chr(92), "/")).name.strip()
    if name != value.strip() or not name.lower().endswith(".json") or len(name) > 255:
        raise HTTPException(422, "Tên file phải là tên JSON hợp lệ")
    return name


@app.get("/api/drive/files/{file_id}/download")
def drive_download(file_id: str, outbox=Depends(get_outbox)):
    try:
        item, content = outbox.read_file(file_id)
    except KeyError:
        raise HTTPException(404, "File not found") from None
    except Exception:
        raise HTTPException(503, "Không đọc được file từ MinIO") from None
    return Response(
        content=content,
        media_type="application/json",
        headers={"Content-Disposition": "attachment; filename*=UTF-8''" + quote(item["name"])},
    )


@app.put("/api/drive/files/{file_id}")
def drive_rename(file_id: str, body: FileRenameRequest, outbox=Depends(get_outbox)):
    try:
        return outbox.rename_file(file_id, drive_filename(body.name))
    except KeyError:
        raise HTTPException(404, "File not found") from None


@app.delete("/api/drive/files/{file_id}")
def drive_delete(file_id: str, outbox=Depends(get_outbox)):
    try:
        item = outbox.delete_file(file_id)
    except KeyError:
        raise HTTPException(404, "File not found") from None
    except Exception:
        raise HTTPException(503, "Không xóa được file khỏi MinIO") from None
    return {"status": "deleted", "id": item["id"], "name": item["name"]}


def article_key(value):
    value = value.strip()
    if not value or len(value) > 256:
        raise HTTPException(422, "Invalid article_id")
    return value


def deliver(outbox, items):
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


@app.get("/health")
def health():
    return {"status": "up", "service": "ingestion-api"}


@app.post("/upload-files", status_code=202)
def upload(files: list[UploadFile] = File(...), folder_id: str = Form(""), outbox=Depends(get_outbox)):
    if len(files) > 10:
        raise HTTPException(413, "Maximum 10 files per request")
    try:
        folder_path = outbox.folder_path(folder_id)
    except KeyError:
        raise HTTPException(404, "Folder not found") from None
    results, items = [], []
    metadata = []
    buffer_rows = {}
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
        event = {"event_id": uuid4().hex, "op": "INGEST_FILE", "file_id": file_id,
                 "s3_key": key, "filename": filename,
                 "received_at": datetime.now(timezone.utc).isoformat()}
        items.append((file_id, event, content))
        metadata.append((file_id, folder_id, filename, len(content), key))
        results.append({"file": filename, "file_id": file_id, "s3_key": key, "status": "queued"})
    outbox.upsert_buffer(list(buffer_rows.values()))
    deliver(outbox, items)
    for file_id, destination, filename, size, key in metadata:
        outbox.add_file(file_id, destination, filename, size, key,
                        datetime.now(timezone.utc).isoformat())
    return {"status": "accepted", "files": results}


def mutate(outbox, op, article_id, article=None):
    event = {"event_id": uuid4().hex, "op": op}
    if article is None:
        event["article_id"] = article_id
        buffer_row = (article_id, "", "", "", "", "", None, True)
    else:
        payload = {**article.model_dump(), "article_id": article_id}
        event["article"] = payload
        buffer_row = (
            article_id, payload["title"].strip(), payload["source"].strip(),
            payload["category"].strip(), payload["clean_content"].strip(),
            payload["published_at"].strip(),
            compute_content_hash(payload["title"], payload["clean_content"]), False,
        )
    outbox.upsert_buffer([buffer_row])
    deliver(outbox, [(article_id, event, None)])
    return {"status": "accepted", "op": op, "article_id": article_id}


@app.post("/api/buffer/mark-synced")
def mark_buffer_synced(body: BufferSyncRequest, outbox=Depends(get_outbox)):
    updated = outbox.mark_buffer_synced(body.article_ids)
    return {"status": "ok", "updated": updated}


@app.post("/articles", status_code=202)
def create(article: Article, outbox=Depends(get_outbox)):
    return mutate(outbox, "UPSERT", article_key(article.article_id), article)


@app.put("/articles/{article_id}", status_code=202)
def update(article_id: str, article: Article, outbox=Depends(get_outbox)):
    return mutate(outbox, "UPSERT", article_key(article_id), article)


@app.delete("/articles/{article_id}", status_code=202)
def delete(article_id: str, outbox=Depends(get_outbox)):
    return mutate(outbox, "DELETE", article_key(article_id))
