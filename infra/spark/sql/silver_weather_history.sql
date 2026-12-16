CREATE TABLE IF NOT EXISTS travel.silver_v2.weather_history (
    province_id STRING NOT NULL,
    destination_id BIGINT,
    observation_date DATE NOT NULL,
    latitude DOUBLE NOT NULL,
    longitude DOUBLE NOT NULL,
    temperature_min_c DOUBLE NOT NULL,
    temperature_mean_c DOUBLE NOT NULL,
    temperature_max_c DOUBLE NOT NULL,
    rain_sum_mm DOUBLE NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
