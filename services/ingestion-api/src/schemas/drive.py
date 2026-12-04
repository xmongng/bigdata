from pydantic import BaseModel


class FolderRequest(BaseModel):
    name: str
    parent_id: str = ""


class FileRenameRequest(BaseModel):
    name: str
