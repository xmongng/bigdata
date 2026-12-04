from contextlib import closing
import os

from fastapi import APIRouter, Depends, HTTPException, Query

from ..dependencies import connection_factory

router = APIRouter()


@router.get("/articles")
def articles(
    limit: int = Query(default=20, ge=1, le=100),
    article_id: str | None = Query(default=None, min_length=1, max_length=256),
    connect=Depends(connection_factory),
):
    fields = ("article_id", "title", "source", "category")
    table = os.environ.get("TRINO_TABLE", "articles").strip() or "articles"
    if not table.replace("_", "").isalnum():
        raise ValueError("Invalid TRINO_TABLE")
    try:
        with closing(connect()) as connection, closing(connection.cursor()) as cursor:
            statement = f"SELECT article_id, title, source, category FROM {table} WHERE NOT is_deleted"
            suffix = " ORDER BY article_id LIMIT " + str(limit)
            if article_id is None:
                cursor.execute(statement + suffix)
            else:
                cursor.execute(statement + " AND article_id = ?" + suffix, (article_id,))
            rows = [dict(zip(fields, row)) for row in cursor.fetchall()]
    except Exception:
        raise HTTPException(503, "Trino query unavailable") from None
    return {"count": len(rows), "articles": rows}
