-- Spark SQL DDL for the isolated DEV Silver Iceberg articles table.
CREATE NAMESPACE IF NOT EXISTS lake_dev.news_db_dev;
CREATE TABLE IF NOT EXISTS lake_dev.news_db_dev.articles (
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
