from pydantic import BaseModel


class Article(BaseModel):
    article_id: str
    title: str
    source: str = ""
    category: str = ""
    clean_content: str = ""
    published_at: str = ""


class BufferSyncRequest(BaseModel):
    article_ids: list[str]
