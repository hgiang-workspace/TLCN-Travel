CREATE TABLE IF NOT EXISTS travel.silver_v2.google_trend (
    observation_sk STRING NOT NULL,
    silver_build_id STRING NOT NULL,

    bronze_manifest_key STRING NOT NULL,
    source_row_index BIGINT NOT NULL,
    source_payload_hash STRING NOT NULL,

    geo_id STRING NOT NULL,
    geo_name STRING NOT NULL,
    keyword STRING NOT NULL,
    search_geo STRING NOT NULL,
    timezone_minutes INT NOT NULL,

    observation_date DATE NOT NULL,
    interest_score INT NOT NULL,
    collected_at_utc TIMESTAMP NOT NULL,

    request_start DATE NOT NULL,
    request_end DATE NOT NULL,
    normalization_group STRING NOT NULL,
    source_is_partial BOOLEAN
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);
