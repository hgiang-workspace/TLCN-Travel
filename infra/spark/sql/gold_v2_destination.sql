CREATE TABLE travel.gold_v2.destination (
    destination_id BIGINT NOT NULL,
    name STRING NOT NULL,
    destination_type STRING NOT NULL,
    province_id STRING NOT NULL
) USING iceberg;
