CREATE TABLE IF NOT EXISTS travel.silver_v2.mia_articles_chunk (
    chunk_id STRING NOT NULL,
    article_id STRING NOT NULL,
    chunk_index INT NOT NULL,
    section_index INT NOT NULL,
    title STRING NOT NULL,
    section_title STRING,
    content STRING NOT NULL,
    province_id STRING NOT NULL,
    destination_id BIGINT NOT NULL,
    source_url STRING NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.silver_v2.mia_images (
    image_id STRING NOT NULL,
    article_id STRING NOT NULL,
    section_index INT,
    image_url STRING NOT NULL,
    image_path STRING NOT NULL,
    alt STRING
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
