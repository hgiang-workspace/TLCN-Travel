CREATE TABLE IF NOT EXISTS travel.gold_v2.blog_entity_mapping (
    chunk_id STRING NOT NULL,
    entity_id STRING NOT NULL,
    canonical_entity_id STRING NOT NULL,
    canonical_name STRING NOT NULL,
    entity_type STRING NOT NULL,
    province_id STRING NOT NULL,
    destination_id BIGINT NOT NULL,
    google_place_id STRING,
    match_score DOUBLE NOT NULL,
    match_method STRING NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
