CREATE TABLE IF NOT EXISTS travel.silver_v2.blog_chunk_entities (
    chunk_id STRING NOT NULL,
    entity_text STRING NOT NULL,
    entity_type STRING NOT NULL,
    source STRING NOT NULL,
    start_offset INT NOT NULL,
    end_offset INT NOT NULL,
    confidence FLOAT,
    label_source STRING NOT NULL,
    model_version STRING
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.silver_v2.entity_registry (
    entity_id STRING NOT NULL,
    entity_name STRING NOT NULL,
    normalized_name STRING NOT NULL,
    entity_type STRING NOT NULL,
    province_id STRING,
    destination_id BIGINT,
    place_id STRING
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
