-- Trino View unifying DEV hot PostgreSQL buffer (unsynced) and DEV Silver Iceberg table.
CREATE OR REPLACE VIEW lake_dev.news_db_dev.articles_live AS
WITH combined AS (
  SELECT
    article_id,
    title,
    source,
    category,
    clean_content,
    published_at,
    content_hash,
    is_deleted,
    CAST(updated_at AS TIMESTAMP(6) WITH TIME ZONE) AS sort_ts,
    2 AS source_priority
  FROM postgresql_dev.app_outbox.article_buffer
  WHERE NOT synced_to_iceberg
  UNION ALL
  SELECT
    article_id,
    title,
    source,
    category,
    clean_content,
    published_at,
    content_hash,
    is_deleted,
    COALESCE(TRY(from_iso8601_timestamp(published_at)), TIMESTAMP '1970-01-01 00:00:00 UTC') AS sort_ts,
    1 AS source_priority
  FROM lake_dev.news_db_dev.articles
),
by_id AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY article_id
      ORDER BY source_priority DESC, sort_ts DESC
    ) AS id_rn
  FROM combined
)
SELECT
  article_id,
  title,
  source,
  category,
  clean_content,
  published_at,
  content_hash,
  is_deleted
FROM by_id
WHERE id_rn = 1 AND NOT is_deleted;
