SCHEMA = (
    "article_id STRING, title STRING, source STRING, category STRING, "
    "clean_content STRING, published_at STRING, content_hash STRING, "
    "is_deleted BOOLEAN, _batch_id LONG"
)


def merge(spark, table, rows, batch_id):
    if not rows:
        return
    incoming = spark.createDataFrame([(*row, batch_id) for row in rows], SCHEMA)
    incoming.createOrReplaceTempView("lakehouse_incoming")
    try:
        # Filter out new article_ids whose normalized content_hash already exists in Iceberg.
        spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW lakehouse_deduped AS
            SELECT c.*
            FROM lakehouse_incoming c
            WHERE c.is_deleted = true
               OR c.content_hash IS NULL
               OR EXISTS (SELECT 1 FROM {table} t WHERE t.article_id = c.article_id)
               OR NOT EXISTS (
                   SELECT 1 FROM {table} t
                   WHERE t.is_deleted = false AND t.content_hash = c.content_hash
               )
        """)
        spark.sql(f"""MERGE INTO {table} AS target
            USING lakehouse_deduped AS changes
            ON target.article_id = changes.article_id
            WHEN MATCHED AND changes._batch_id > target._batch_id THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
    finally:
        spark.catalog.dropTempView("lakehouse_deduped")
        spark.catalog.dropTempView("lakehouse_incoming")
