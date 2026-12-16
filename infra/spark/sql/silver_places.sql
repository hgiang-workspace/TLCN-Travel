CREATE TABLE IF NOT EXISTS travel.silver_v2.tripadvisor_place (
    place_id STRING NOT NULL,
    source_url STRING NOT NULL,
    name STRING,
    place_type_raw STRING,
    province_id STRING,
    destination_id BIGINT,
    province_raw STRING,
    rating DOUBLE
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.silver_v2.foody_places (
    place_id STRING NOT NULL,
    source_url STRING NOT NULL,
    name STRING,
    place_type_raw STRING,
    province_id STRING,
    destination_id BIGINT,
    province_raw STRING,
    city_raw STRING,
    district STRING,
    address STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    rating DOUBLE,
    rating_quality DOUBLE,
    rating_price DOUBLE,
    rating_service DOUBLE,
    rating_location DOUBLE,
    source_review_count BIGINT,
    price_min DECIMAL(18,2),
    price_max DECIMAL(18,2),
    open_time STRING,
    close_time STRING
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.silver_v2.tripadvisor_review (
    review_id STRING NOT NULL,
    place_id STRING NOT NULL,
    title STRING,
    content STRING
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.silver_v2.tiktok_videos (
    video_id STRING NOT NULL,
    source_url STRING NOT NULL,
    description STRING,
    province_id STRING,
    destination_id BIGINT
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.silver_v2.tiktok_comments (
    comment_id STRING NOT NULL,
    video_id STRING NOT NULL,
    content STRING NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.silver_v2.booking_place (
    place_id STRING NOT NULL,
    source_url STRING NOT NULL,
    name STRING,
    province_id STRING,
    destination_id BIGINT,
    address STRING,
    rating DOUBLE,
    province_method STRING NOT NULL,
    price_vnd BIGINT
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
