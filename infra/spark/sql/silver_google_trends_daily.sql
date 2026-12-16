CREATE TABLE IF NOT EXISTS travel.silver_v2.google_trends_daily (
    province_id STRING NOT NULL,
    destination_id BIGINT,
    keyword STRING NOT NULL,
    search_geo STRING NOT NULL,
    observation_date DATE NOT NULL,
    interest_score INT NOT NULL,
    source_is_partial BOOLEAN
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
