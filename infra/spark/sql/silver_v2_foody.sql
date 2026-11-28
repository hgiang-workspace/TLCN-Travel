CREATE TABLE IF NOT EXISTS travel.silver_v2.foody_place_observation (
    observation_sk STRING NOT NULL,
    silver_build_id STRING NOT NULL,

    source_record_sk STRING NOT NULL,
    bronze_batch_id STRING NOT NULL,
    bronze_manifest_key STRING NOT NULL,
    source_row_index BIGINT NOT NULL,

    name STRING,
    address STRING,
    province_raw STRING,
    city_raw STRING,
    district_raw STRING,
    entity_type_raw STRING,

    latitude DOUBLE,
    longitude DOUBLE,

    rating_source DOUBLE,
    rating_scale DOUBLE,
    rating_scale_verified BOOLEAN NOT NULL,
    review_count BIGINT,

    price_min_source DOUBLE,
    price_max_source DOUBLE,
    currency STRING,
    price_unit_verified BOOLEAN NOT NULL,

    source_url STRING,
    source_payload_hash STRING NOT NULL,
    quality_codes ARRAY<STRING> NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);