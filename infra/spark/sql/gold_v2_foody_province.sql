CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_foody_province (
    gold_build_id STRING NOT NULL,
    province_id STRING NOT NULL,
    province_name STRING NOT NULL,
    region_id STRING NOT NULL,
    region_name STRING NOT NULL,

    place_count BIGINT NOT NULL,
    rated_place_count BIGINT NOT NULL,
    rating_sum DOUBLE,
    priced_place_count BIGINT NOT NULL,

    silver_build_id STRING NOT NULL,
    silver_snapshot_id BIGINT NOT NULL,
    mapping_sha256 STRING NOT NULL,
    geography_version STRING NOT NULL
)
USING iceberg
LOCATION 's3://travel-lakehouse/warehouse/gold_v2/fact_foody_province'
TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'zstd'
);