CREATE TABLE IF NOT EXISTS travel.silver_v2.osm_place (
    osm_id BIGINT NOT NULL,
    osm_type STRING NOT NULL,
    name STRING,
    name_vi STRING,
    name_en STRING,
    category STRING NOT NULL,
    subcategory STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    geometry BINARY,
    address STRING,
    tags MAP<STRING, STRING>,
    osm_updated_at TIMESTAMP,
    collected_at TIMESTAMP NOT NULL
) USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd',
    'write.merge.isolation-level' = 'serializable'
);
