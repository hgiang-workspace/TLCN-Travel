CREATE TABLE IF NOT EXISTS travel.gold_v2.blog_chunk_attractions (
    chunk_id STRING NOT NULL,
    entity_id STRING NOT NULL,
    google_place_id STRING NOT NULL,
    province_id STRING NOT NULL,
    destination_id BIGINT NOT NULL,
    match_priority INT NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
