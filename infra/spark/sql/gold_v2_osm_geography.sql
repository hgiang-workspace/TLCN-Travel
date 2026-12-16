CREATE TABLE travel.gold_v2.destination_boundary (
    destination_id BIGINT NOT NULL,
    latitude DOUBLE,
    longitude DOUBLE,
    geometry BINARY,
    radius_km DOUBLE,
    boundary_source STRING,
    boundary_source_id STRING,
    boundary_method STRING NOT NULL,
    boundary_version STRING,
    boundary_status STRING NOT NULL
) USING iceberg;

CREATE TABLE travel.gold_v2.osm_place_destination (
    osm_type STRING NOT NULL,
    osm_id BIGINT NOT NULL,
    destination_id BIGINT,
    province_id STRING,
    assignment_method STRING,
    assignment_status STRING NOT NULL,
    assigned_at TIMESTAMP NOT NULL
) USING iceberg;
