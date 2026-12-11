CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_foody_map_place (
    observation_sk STRING NOT NULL,
    gold_build_id STRING NOT NULL,
    silver_build_id STRING NOT NULL,
    silver_snapshot_id BIGINT NOT NULL,
    bronze_manifest_key STRING NOT NULL,
    source_payload_hash STRING NOT NULL,
    mapping_sha256 STRING NOT NULL,
    boundary_sha256 STRING NOT NULL,

    province_id STRING NOT NULL,
    province_name STRING NOT NULL,
    region_id STRING NOT NULL,
    region_name STRING NOT NULL,
    province_raw STRING,
    city_raw STRING,
    name STRING,
    address STRING,
    source_url STRING,
    review_count BIGINT,

    rating_source DOUBLE,
    rating_valid BOOLEAN NOT NULL,
    price_min_source DOUBLE,
    price_max_source DOUBLE,
    price_valid BOOLEAN NOT NULL,
    latitude DOUBLE,
    longitude DOUBLE,
    location_status STRING NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);
