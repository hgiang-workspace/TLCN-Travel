CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_transport_offer (
    offer_sk STRING NOT NULL,
    gold_build_id STRING NOT NULL,
    silver_build_id STRING NOT NULL,
    silver_snapshot_id BIGINT NOT NULL,

    requested_origin STRING,
    requested_destination STRING,
    pickup_raw STRING,
    dropoff_raw STRING,

    transport_type STRING,
    operator_name STRING,
    departure_date DATE,
    collected_at_utc TIMESTAMP,

    price_vnd DECIMAL(18, 2) NOT NULL,
    duration_min INT NOT NULL,

    source_url STRING,
    bronze_manifest_key STRING NOT NULL,
    route_screening_status STRING NOT NULL,
    route_screening_method STRING NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);