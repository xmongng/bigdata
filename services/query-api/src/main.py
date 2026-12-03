from contextlib import closing
import os

from fastapi import Depends, FastAPI, HTTPException, Query

app = FastAPI(title="Vietnamese News Lakehouse Query API")


def connection_factory():
    import trino

    catalog = os.environ.get("TRINO_CATALOG", "lake").strip()
    schema = os.environ.get("TRINO_SCHEMA", "news_db").strip()
    if not catalog or not schema:
        raise ValueError("TRINO_CATALOG and TRINO_SCHEMA must be set")

    return lambda: trino.dbapi.connect(
        host=os.environ["TRINO_HOST"], port=int(os.getenv("TRINO_PORT", "8080")),
        user=os.environ["TRINO_USER"], catalog=catalog, schema=schema,
        request_timeout=5, max_attempts=2,
    )


@app.get("/health")
def health():
    return {"status": "up", "service": "query-api"}


@app.get("/articles")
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
