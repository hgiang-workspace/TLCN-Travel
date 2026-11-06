-- EXECUTION-GATED FINAL PROPOSAL. Do not execute without separate approval.
-- Iceberg does not enforce the logical keys/FKs documented below.
CREATE NAMESPACE IF NOT EXISTS travel.silver_v2;

CREATE TABLE travel.silver_v2.source_record (
  source_record_sk STRING NOT NULL, source_id STRING NOT NULL, batch_id STRING NOT NULL,
  source_row_index BIGINT NOT NULL, bronze_object_uri STRING NOT NULL,
  bronze_object_sha256 STRING NOT NULL, payload_hash STRING NOT NULL,
  source_record_id STRING, source_uri STRING, ingested_at_utc TIMESTAMP NOT NULL,
  quality_status STRING NOT NULL, silver_build_id STRING NOT NULL
) USING iceberg; -- logical PK: source_record_sk

CREATE TABLE travel.silver_v2.source_place (
  source_place_version_sk STRING NOT NULL, place_id STRING NOT NULL, source_id STRING NOT NULL,
  place_name STRING, place_type_raw STRING, address_raw STRING, province_raw STRING,
  district_raw STRING, latitude DOUBLE, longitude DOUBLE, resolved_geo_id STRING,
  geo_mapping_version STRING, geo_mapping_status STRING NOT NULL,
  effective_from_utc TIMESTAMP NOT NULL, effective_to_utc TIMESTAMP, is_current BOOLEAN NOT NULL,
  attribute_hash STRING NOT NULL, first_seen_source_record_sk STRING NOT NULL,
  silver_build_id STRING NOT NULL
) USING iceberg; -- PK: source_place_version_sk; non-overlapping [from,to) per place_id

CREATE TABLE travel.silver_v2.source_record_place (
  source_record_place_sk STRING NOT NULL, source_record_sk STRING NOT NULL, place_id STRING,
  mapping_version STRING NOT NULL, mapping_status STRING NOT NULL, mapping_method STRING,
  confidence DOUBLE, decided_at_utc TIMESTAMP NOT NULL, silver_build_id STRING NOT NULL
) USING iceberg;

CREATE TABLE travel.silver_v2.place_rating_observation (
  rating_observation_sk STRING NOT NULL, source_record_sk STRING NOT NULL, place_id STRING,
  observed_at_utc TIMESTAMP, observed_at_raw STRING, rating DOUBLE, rating_scale DOUBLE,
  review_count BIGINT, quality_status STRING NOT NULL, silver_build_id STRING NOT NULL
) USING iceberg;

CREATE TABLE travel.silver_v2.place_rating_aspect_observation (
  rating_aspect_observation_sk STRING NOT NULL, rating_observation_sk STRING NOT NULL,
  aspect_code_raw STRING NOT NULL, aspect_ordinal BIGINT NOT NULL, rating DOUBLE,
  rating_scale DOUBLE, quality_status STRING NOT NULL, silver_build_id STRING NOT NULL
) USING iceberg;

CREATE TABLE travel.silver_v2.place_price_observation (
  price_observation_sk STRING NOT NULL, source_record_sk STRING NOT NULL, place_id STRING,
  price_min DOUBLE, price_max DOUBLE, currency STRING, price_unit_raw STRING,
  quality_status STRING NOT NULL, silver_build_id STRING NOT NULL
) USING iceberg;

CREATE TABLE travel.silver_v2.review (
  review_sk STRING NOT NULL, source_record_sk STRING NOT NULL, review_ordinal BIGINT NOT NULL,
  raw_review_id STRING, logical_review_id STRING, place_id STRING, review_title STRING,
  review_text STRING NOT NULL, review_rating DOUBLE, rating_scale DOUBLE, language_code STRING,
  review_created_at_utc TIMESTAMP, event_at_utc TIMESTAMP, quality_status STRING NOT NULL,
  dedup_status STRING NOT NULL, enrichment_generation_id STRING NOT NULL,
  silver_build_id STRING NOT NULL
) USING iceberg; -- only successfully matched/eligible enrichment occurrences

CREATE TABLE travel.silver_v2.review_sentiment (
  review_sk STRING NOT NULL, enrichment_generation_id STRING NOT NULL,
  legacy_review_sentiment_id STRING NOT NULL, sentiment_label STRING NOT NULL,
  confidence DOUBLE, input_text_hash STRING NOT NULL, model_id STRING NOT NULL,
  model_fingerprint STRING NOT NULL, config_fingerprint STRING NOT NULL,
  processing_run_id STRING NOT NULL, preprocessing_provenance STRING NOT NULL,
  silver_build_id STRING NOT NULL
) USING iceberg; -- logical PK: review_sk,generation

CREATE TABLE travel.silver_v2.review_aspect_sentiment (
  review_sk STRING NOT NULL, enrichment_generation_id STRING NOT NULL, aspect_code STRING NOT NULL,
  legacy_aspect_sentiment_id STRING NOT NULL, sentiment_label STRING NOT NULL, confidence DOUBLE NOT NULL,
  mention_count BIGINT NOT NULL, aggregation_method STRING NOT NULL, input_text_hash STRING NOT NULL,
  taxonomy_version STRING NOT NULL, taxonomy_mapping_fingerprint STRING NOT NULL,
  taxonomy_provenance STRING NOT NULL, silver_build_id STRING NOT NULL
) USING iceberg; -- logical PK: review_sk,generation,aspect_code

CREATE TABLE travel.silver_v2.data_quality_issue (
  quality_issue_sk STRING NOT NULL, source_record_sk STRING, review_sk STRING,
  validation_stage STRING NOT NULL, reason_code STRING NOT NULL, severity STRING NOT NULL,
  evidence_id STRING, silver_build_id STRING NOT NULL
) USING iceberg; -- no raw review/segment text in evidence
