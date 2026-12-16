CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_search_interest_monthly_current (
    province_id STRING NOT NULL,
    destination_id BIGINT,
    province_name STRING NOT NULL,
    keyword STRING NOT NULL,
    search_geo STRING NOT NULL,
    normalization_group STRING NOT NULL,
    request_start DATE NOT NULL,
    request_end DATE NOT NULL,
    period_start DATE NOT NULL,
    interest_score DOUBLE NOT NULL,
    available_days INT NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_weather_monthly_current (
    province_id STRING NOT NULL,
    destination_id BIGINT,
    province_name STRING NOT NULL,
    source_point_sk STRING NOT NULL,
    latitude DOUBLE NOT NULL,
    longitude DOUBLE NOT NULL,
    period_start DATE NOT NULL,
    temperature_mean_c DOUBLE NOT NULL,
    rain_sum_mm DOUBLE NOT NULL,
    expected_days INT NOT NULL,
    available_days INT NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_tourism_event_current (
    event_id STRING NOT NULL,
    event_name STRING NOT NULL,
    event_type STRING,
    province_id STRING,
    destination_id BIGINT,
    province_name STRING,
    location STRING,
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    description STRING,
    source STRING NOT NULL,
    source_url STRING NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_foody_map_place_current (
    place_id STRING NOT NULL,
    province_id STRING NOT NULL,
    destination_id BIGINT,
    province_name STRING NOT NULL,
    region_id STRING NOT NULL,
    region_name STRING NOT NULL,
    name STRING,
    address STRING,
    source_url STRING NOT NULL,
    review_count BIGINT,
    rating DOUBLE,
    price_min DOUBLE,
    price_max DOUBLE,
    latitude DOUBLE,
    longitude DOUBLE,
    location_status STRING NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_transport_offer_current (
    offer_sk STRING NOT NULL,
    requested_origin STRING NOT NULL,
    requested_destination STRING NOT NULL,
    origin_province_id STRING,
    origin_destination_id BIGINT,
    destination_province_id STRING,
    destination_destination_id BIGINT,
    pickup_raw STRING,
    dropoff_raw STRING,
    transport_type STRING NOT NULL,
    operator_name STRING NOT NULL,
    departure_date DATE NOT NULL,
    collected_at_utc TIMESTAMP,
    price_vnd DECIMAL(18,2) NOT NULL,
    duration_min INT NOT NULL,
    source_url STRING
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
