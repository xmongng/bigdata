import os


def connection_factory():
    import trino

    catalog = os.environ.get("TRINO_CATALOG", "lake").strip()
    schema = os.environ.get("TRINO_SCHEMA", "news_db").strip()
    if not catalog or not schema:
        raise ValueError("TRINO_CATALOG and TRINO_SCHEMA must be set")

    return lambda: trino.dbapi.connect(
        host=os.environ["TRINO_HOST"],
        port=int(os.getenv("TRINO_PORT", "8080")),
        user=os.environ["TRINO_USER"],
        catalog=catalog,
        schema=schema,
        request_timeout=5,
        max_attempts=2,
    )
