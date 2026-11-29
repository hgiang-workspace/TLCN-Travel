CREATE TABLE IF NOT EXISTS travel.silver_v2.foody_place_observation (
    observation_sk STRING NOT NULL,
    silver_build_id STRING NOT NULL,

    bronze_manifest_key STRING NOT NULL,
    source_row_index BIGINT NOT NULL,

    name STRING,
    address STRING,
    province_raw STRING,
    city_raw STRING,
    district_raw STRING,

    latitude DOUBLE,
    longitude DOUBLE,

    rating_source DOUBLE,
    rating_scale DOUBLE,
    review_count BIGINT,

    price_min_source DOUBLE,
    price_max_source DOUBLE,
    currency STRING,

    source_url STRING,
    source_payload_hash STRING NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);
