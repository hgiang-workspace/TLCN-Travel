CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_foody_price_rating (
    observation_sk STRING NOT NULL,
    gold_build_id STRING NOT NULL,
    silver_build_id STRING NOT NULL,
    silver_snapshot_id BIGINT NOT NULL,
    name STRING NOT NULL,
    address STRING,
    province_raw STRING,
    city_raw STRING,
    district_raw STRING,
    rating_source DOUBLE NOT NULL,
    rating_scale DOUBLE NOT NULL,
    review_count BIGINT,
    price_min_source DOUBLE NOT NULL,
    price_max_source DOUBLE NOT NULL,
    price_midpoint_vnd DOUBLE NOT NULL,
    currency STRING NOT NULL,
    source_url STRING NOT NULL,
    bronze_manifest_key STRING NOT NULL,
    source_payload_hash STRING NOT NULL
)
USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
