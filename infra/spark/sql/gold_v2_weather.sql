CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_weather_monthly (
    weather_month_sk STRING NOT NULL,
    gold_build_id STRING NOT NULL,
    source_point_sk STRING NOT NULL,
    location_label_raw STRING NOT NULL,
    latitude DOUBLE NOT NULL,
    longitude DOUBLE NOT NULL,
    period_start DATE NOT NULL,
    temperature_mean_c DOUBLE NOT NULL,
    rain_sum_mm DOUBLE NOT NULL,
    expected_days INT NOT NULL,
    available_days INT NOT NULL,
    valid_temperature_days INT NOT NULL,
    valid_rain_days INT NOT NULL,
    month_complete BOOLEAN NOT NULL,
    temperature_unit STRING NOT NULL,
    rain_unit STRING NOT NULL,
    source_timezone STRING NOT NULL,
    source_uri STRING NOT NULL,
    source_collected_at_raw STRING NOT NULL,
    silver_build_id STRING NOT NULL,
    silver_snapshot_id STRING NOT NULL,
    bronze_manifest_key STRING NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);
