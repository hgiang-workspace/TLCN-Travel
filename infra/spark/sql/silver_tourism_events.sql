CREATE TABLE IF NOT EXISTS travel.silver_v2.tourism_events (
    event_id STRING NOT NULL,
    event_name STRING NOT NULL,
    event_type STRING,
    province_id STRING,
    destination_id BIGINT,
    location STRING,
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    description STRING,
    source STRING NOT NULL,
    source_url STRING NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
