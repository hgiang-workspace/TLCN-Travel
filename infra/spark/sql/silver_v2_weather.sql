CREATE TABLE IF NOT EXISTS travel.silver_v2.weather_daily (
    observation_sk STRING NOT NULL,
    silver_build_id STRING NOT NULL,
    source_record_sk STRING NOT NULL,
    bronze_batch_id STRING NOT NULL,
    bronze_manifest_key STRING NOT NULL,
    source_row_index BIGINT NOT NULL,
    source_payload_hash STRING NOT NULL,
    source_file STRING NOT NULL,
    source_uri STRING,
    source_point_sk STRING NOT NULL,
    location_label_raw STRING NOT NULL,
    latitude DOUBLE NOT NULL,
    longitude DOUBLE NOT NULL,
    source_date_raw STRING NOT NULL,
    source_date DATE NOT NULL,
    temperature_2m_min_source DOUBLE NOT NULL,
    temperature_2m_mean_source DOUBLE NOT NULL,
    temperature_2m_max_source DOUBLE NOT NULL,
    rain_sum_source DOUBLE NOT NULL,
    temperature_unit STRING,
    rain_unit STRING,
    source_timezone STRING,
    source_collected_at_raw STRING,
    units_verified BOOLEAN NOT NULL,
    date_timezone_verified BOOLEAN NOT NULL,
    quality_codes ARRAY<STRING> NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);
