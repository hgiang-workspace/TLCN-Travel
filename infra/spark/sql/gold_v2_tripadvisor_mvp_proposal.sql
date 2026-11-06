-- PROPOSAL ONLY. Do not execute without separate approval.
CREATE NAMESPACE IF NOT EXISTS travel.gold_v2;

CREATE TABLE travel.gold_v2.dim_place (
  place_id STRING NOT NULL,
  source_id STRING NOT NULL,
  place_name STRING,
  place_type_raw STRING,
  address_raw STRING,
  province_raw STRING,
  district_raw STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  resolved_geo_id STRING,
  geo_mapping_status STRING NOT NULL,
  silver_source_place_snapshot_id BIGINT NOT NULL,
  gold_build_id STRING NOT NULL
) USING iceberg; -- logical PK: place_id

CREATE TABLE travel.gold_v2.fact_place_overview (
  place_id STRING NOT NULL,
  source_rating DOUBLE,
  source_rating_scale DOUBLE,
  source_review_count BIGINT,
  source_rating_recorded_at_utc TIMESTAMP,
  source_rating_time_basis STRING,
  eligible_review_count BIGINT NOT NULL,
  positive_review_count BIGINT NOT NULL,
  neutral_review_count BIGINT NOT NULL,
  negative_review_count BIGINT NOT NULL,
  positive_review_share DOUBLE,
  neutral_review_share DOUBLE,
  negative_review_share DOUBLE,
  review_identity_basis STRING NOT NULL,
  gold_build_id STRING NOT NULL
) USING iceberg; -- logical PK: place_id

CREATE TABLE travel.gold_v2.fact_place_aspect (
  place_id STRING NOT NULL,
  aspect_code STRING NOT NULL,
  aspect_review_count BIGINT NOT NULL,
  positive_review_count BIGINT NOT NULL,
  neutral_review_count BIGINT NOT NULL,
  negative_review_count BIGINT NOT NULL,
  total_mention_count BIGINT NOT NULL,
  positive_review_share DOUBLE NOT NULL,
  negative_review_share DOUBLE NOT NULL,
  taxonomy_version STRING NOT NULL,
  taxonomy_mapping_fingerprint STRING NOT NULL,
  review_identity_basis STRING NOT NULL,
  gold_build_id STRING NOT NULL
) USING iceberg; -- logical PK: place_id, aspect_code
