CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_tourism_event (
    event_sk STRING NOT NULL,
    gold_build_id STRING NOT NULL,

    geo_id STRING NOT NULL,
    event_name STRING NOT NULL,
    event_type_raw STRING,
    description STRING,
    province_raw STRING NOT NULL,
    location_raw STRING,

    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    start_month DATE NOT NULL,
    end_month DATE NOT NULL,
    date_precision STRING NOT NULL,

    source STRING NOT NULL,
    source_url STRING NOT NULL,
    collected_at_utc TIMESTAMP NOT NULL,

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