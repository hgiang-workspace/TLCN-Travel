CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_search_interest_monthly (
    observation_sk STRING NOT NULL,
    gold_build_id STRING NOT NULL,

    geo_id STRING NOT NULL,
    geo_name STRING NOT NULL,
    keyword STRING NOT NULL,
    search_geo STRING NOT NULL,
    category INT NOT NULL,
    search_property STRING NOT NULL,
    timezone_minutes INT NOT NULL,

    period_start DATE NOT NULL,
    interest_score INT NOT NULL,

    request_start DATE NOT NULL,
    request_end DATE NOT NULL,
    normalization_group STRING NOT NULL,
    normalization_scope STRING NOT NULL,

    collected_at_utc TIMESTAMP NOT NULL,
    source_is_partial BOOLEAN,

    silver_build_id STRING NOT NULL,
    silver_snapshot_id BIGINT NOT NULL,
    bronze_manifest_key STRING NOT NULL,
    source_payload_hash STRING NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);