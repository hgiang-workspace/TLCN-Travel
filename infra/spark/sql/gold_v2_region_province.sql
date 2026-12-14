CREATE TABLE travel.gold_v2.region (
    region_id STRING NOT NULL,
    name STRING NOT NULL
) USING iceberg;

CREATE TABLE travel.gold_v2.province (
    province_id STRING NOT NULL,
    name STRING NOT NULL,
    region_id STRING NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE
) USING iceberg;
