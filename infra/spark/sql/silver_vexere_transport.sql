CREATE TABLE IF NOT EXISTS travel.silver_v2.vexere_transport (
    offer_sk STRING NOT NULL,
    requested_origin STRING,
    requested_destination STRING,
    origin_province_id STRING,
    origin_destination_id BIGINT,
    destination_province_id STRING,
    destination_destination_id BIGINT,
    pickup_raw STRING,
    dropoff_raw STRING,
    transport_type STRING,
    operator_name STRING,
    vehicle_type STRING,
    departure_time_raw STRING,
    arrival_time_raw STRING,
    departure_date DATE,
    collected_at_utc TIMESTAMP,
    price_vnd DECIMAL(18, 2),
    duration_min INTEGER,
    source_url STRING,
    route_screening_status STRING NOT NULL,
    quality_codes ARRAY<STRING> NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
