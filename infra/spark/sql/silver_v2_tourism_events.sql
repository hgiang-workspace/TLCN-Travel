CREATE TABLE IF NOT EXISTS travel.silver_v2.tourism_event (
    event_sk STRING NOT NULL,
    silver_build_id STRING NOT NULL,

    source_record_sk STRING NOT NULL,
    bronze_batch_id STRING NOT NULL,
    bronze_manifest_key STRING NOT NULL,
    source_row_index BIGINT NOT NULL,
    source_payload_hash STRING NOT NULL,

    source_event_id STRING NOT NULL,
    event_name STRING NOT NULL,
    event_type_raw STRING,
    description STRING,

    province_raw STRING NOT NULL,
    location_raw STRING,
    geo_id STRING,
    mapping_basis STRING NOT NULL,
    mapping_status STRING NOT NULL,
    mapping_sha256 STRING NOT NULL,

    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    date_precision STRING NOT NULL,

    source STRING NOT NULL,
    source_url STRING NOT NULL,
    collected_at_utc TIMESTAMP NOT NULL,
    collected_at_raw STRING NOT NULL,

    quality_codes ARRAY<STRING> NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);