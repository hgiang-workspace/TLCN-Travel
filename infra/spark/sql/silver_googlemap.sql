CREATE TABLE IF NOT EXISTS travel.silver_v2.googlemap_attractions (
    google_place_id STRING NOT NULL,
    entity_id STRING NOT NULL,
    source_entity_ids ARRAY<STRING> NOT NULL,
    province_id STRING NOT NULL,
    destination_id BIGINT NOT NULL,
    name STRING,
    address STRING,
    latitude DOUBLE NOT NULL,
    longitude DOUBLE NOT NULL,
    rating DOUBLE,
    description STRING,
    images ARRAY<STRING> NOT NULL,
    source_url STRING NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.silver_v2.googlemap_reviews (
    review_id STRING NOT NULL,
    google_place_id STRING NOT NULL,
    rating INT,
    review_text STRING,
    time_text STRING,
    sentiment STRING,
    sentiment_score DOUBLE
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS travel.silver_v2.googlemap_review_aspects (
    review_id STRING NOT NULL,
    aspect STRING NOT NULL,
    aspect_text STRING NOT NULL,
    sentiment STRING NOT NULL,
    sentiment_score DOUBLE NOT NULL,
    start_offset INT NOT NULL,
    end_offset INT NOT NULL,
    keywords ARRAY<STRING> NOT NULL
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
