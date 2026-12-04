from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from urllib.parse import quote
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import FileResponse, RedirectResponse, Response

from ..dependencies import get_outbox
from ..outbox import DuplicateFolderError
from ..schemas.drive import FileRenameRequest, FolderRequest

router = APIRouter()
WEB = Path(__file__).resolve().parents[2] / "web"


def drive_filename(value: str) -> str:
    name = PurePosixPath(value.replace(chr(92), "/")).name.strip()
    if name != value.strip() or not name.lower().endswith(".json") or len(name) > 255:
        raise HTTPException(422, "Tên file phải là tên JSON hợp lệ")
    return name


@router.get("/", include_in_schema=False)
def home():
    return RedirectResponse("/drive", status_code=307)


@router.get("/drive", include_in_schema=False)
def drive_page():
    return FileResponse(WEB / "index.html")


@router.get("/drive/{asset}", include_in_schema=False)
def drive_asset(asset: str):
    if asset not in {"drive.css", "drive.js"}:
        raise HTTPException(404)
    return FileResponse(WEB / asset)


@router.get("/api/drive")
def drive_list(folder_id: str = "", outbox=Depends(get_outbox)):
    try:
        return outbox.list_folder(folder_id)
    except KeyError:
        raise HTTPException(404, "Folder not found") from None


@router.post("/api/drive/folders", status_code=201)
def drive_create_folder(body: FolderRequest, outbox=Depends(get_outbox)):
    name = body.name.strip()
    if not name or len(name) > 120 or name in {".", ".."} or any(c in name for c in "/\\\x00"):
        raise HTTPException(422, "Invalid folder name")
    folder_id = uuid4().hex
    try:
        outbox.create_folder(folder_id, body.parent_id, name, datetime.now(timezone.utc).isoformat())
    except KeyError:
        raise HTTPException(404, "Parent folder not found") from None
    except DuplicateFolderError:
        raise HTTPException(409, "Folder name already exists here") from None
    return {"id": folder_id, "name": name, "parent_id": body.parent_id}


@router.get("/api/drive/files/{file_id}/download")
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


@router.put("/api/drive/files/{file_id}")
def drive_rename(file_id: str, body: FileRenameRequest, outbox=Depends(get_outbox)):
    try:
        return outbox.rename_file(file_id, drive_filename(body.name))
    except KeyError:
        raise HTTPException(404, "File not found") from None


@router.delete("/api/drive/files/{file_id}")
def drive_delete(file_id: str, outbox=Depends(get_outbox)):
    try:
        item = outbox.delete_file(file_id)
    except KeyError:
        raise HTTPException(404, "File not found") from None
    except Exception:
        raise HTTPException(503, "Không xóa được file khỏi MinIO") from None
    return {"status": "deleted", "id": item["id"], "name": item["name"]}
