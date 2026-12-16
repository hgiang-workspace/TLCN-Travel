CREATE TABLE IF NOT EXISTS travel.silver_v2.place (
    place_id STRING NOT NULL,
    name STRING,
    category STRING,
    subcategory STRING,
    province_id STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    address STRING,
    geometry BINARY,
    merged_into_place_id STRING
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.silver_v2.place_source_mapping (
    source STRING NOT NULL,
    source_key STRING NOT NULL,
    place_id STRING NOT NULL,
    match_method STRING NOT NULL,
    match_score DOUBLE
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.silver_v2.place_match_candidate (
    left_source STRING NOT NULL,
    left_key STRING NOT NULL,
    right_source STRING NOT NULL,
    right_key STRING NOT NULL,
    name_score DOUBLE NOT NULL,
    distance_m DOUBLE,
    address_score DOUBLE,
    type_compatible BOOLEAN,
    geometry_relation STRING,
    status STRING NOT NULL,
    decision_method STRING NOT NULL,
    reason STRING NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
