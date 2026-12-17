CREATE TABLE IF NOT EXISTS travel.silver_v2.blog_articles_chunk (
    chunk_id STRING NOT NULL,
    article_id STRING NOT NULL,
    chunk_index INT NOT NULL,
    source STRING NOT NULL,
    source_url STRING NOT NULL,
    title STRING NOT NULL,
    section_title STRING,
    content STRING NOT NULL,
    published_at TIMESTAMP
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.silver_v2.blog_article_destinations (
    article_id STRING NOT NULL,
    province_id STRING NOT NULL,
    destination_id BIGINT NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
