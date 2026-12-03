-- Spark SQL DDL for the Silver Iceberg articles table.
-- Adjust catalog/namespace via ICEBERG_CATALOG / ICEBERG_NAMESPACE if needed.
CREATE NAMESPACE IF NOT EXISTS lake.news_db;
CREATE TABLE IF NOT EXISTS lake.news_db.articles (
    article_id STRING NOT NULL,
    title STRING,
    source STRING,
    category STRING,
    clean_content STRING,
    published_at STRING,
    content_hash STRING,
    is_deleted BOOLEAN NOT NULL,
    _batch_id BIGINT NOT NULL
) USING iceberg;
