CREATE TABLE IF NOT EXISTS travel.silver_v2.vexere_offer_reviewed (
    offer_sk STRING NOT NULL,
    silver_build_id STRING NOT NULL,

    source_record_sk STRING NOT NULL,
    bronze_batch_id STRING NOT NULL,
    bronze_manifest_key STRING NOT NULL,
    source_row_index BIGINT NOT NULL,

    requested_origin STRING,
    requested_destination STRING,
    pickup_raw STRING,
    dropoff_raw STRING,

    operator_name STRING,
    transport_type STRING,
    vehicle_type STRING,

    departure_time_raw STRING,
    arrival_time_raw STRING,
    departure_date_raw STRING,
    departure_date DATE,
    crawl_date_raw STRING,
    crawl_date DATE,
    collected_at_raw STRING,
    collected_at_utc TIMESTAMP,

    price_vnd DECIMAL(18, 2),
    duration_min INT,

    source_card_text STRING,
    source_url STRING,

    route_screening_status STRING NOT NULL,
    route_screening_method STRING NOT NULL,
    quality_codes ARRAY<STRING> NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);
