-- PROPOSAL ONLY. Do not execute without separate owner approval.
-- Existing travel.silver_v2.source_record and data_quality_issue are reused.
-- Iceberg does not enforce the documented logical PK/FK constraints.

CREATE TABLE travel.silver_v2.foody_place (
  foody_place_sk STRING NOT NULL,
  source_record_sk STRING NOT NULL,
  source_place_id STRING NOT NULL,
  source_url STRING NOT NULL,
  place_name STRING NOT NULL,
  place_type_raw STRING NOT NULL,
  province_raw STRING NOT NULL,
  city_raw STRING NOT NULL,
  district_raw STRING NOT NULL,
  address_raw STRING NOT NULL,
  latitude DOUBLE NOT NULL,
  longitude DOUBLE NOT NULL,
  source_rating DOUBLE,
  source_review_count BIGINT NOT NULL,
  rating_quality DOUBLE,
  rating_price DOUBLE,
  rating_service DOUBLE,
  rating_location DOUBLE,
  price_min_raw DECIMAL(18,2),
  price_max_raw DECIMAL(18,2),
  open_time_raw STRING NOT NULL,
  close_time_raw STRING NOT NULL
) USING iceberg;
-- Logical PK: foody_place_sk. FK source_record_sk -> source_record.

CREATE TABLE travel.silver_v2.tiktok_video (
  tiktok_video_sk STRING NOT NULL,
  source_record_sk STRING NOT NULL,
  source_video_id STRING NOT NULL,
  content_url STRING NOT NULL,
  description STRING NOT NULL,
  keyword_raw STRING NOT NULL,
  category_raw STRING NOT NULL,
  crawl_scope_province_raw STRING NOT NULL,
  hashtags ARRAY<STRING> NOT NULL,
  crawl_time_raw STRING NOT NULL,
  like_count BIGINT NOT NULL,
  reported_comment_count BIGINT NOT NULL,
  collected_comment_count BIGINT NOT NULL,
  share_count BIGINT
) USING iceberg;
-- Logical PK: tiktok_video_sk. Repeated provider video IDs remain occurrences.

CREATE TABLE travel.silver_v2.tiktok_comment (
  tiktok_comment_sk STRING NOT NULL,
  tiktok_video_sk STRING NOT NULL,
  source_record_sk STRING NOT NULL,
  comment_ordinal BIGINT NOT NULL,
  source_comment_id_raw STRING NOT NULL,
  comment_text STRING NOT NULL
) USING iceberg;
-- Logical PK: tiktok_comment_sk. FK tiktok_video_sk -> tiktok_video.
-- Repeated provider comment IDs are not deduplicated.

CREATE TABLE travel.silver_v2.vexere_offer (
  vexere_offer_sk STRING NOT NULL,
  source_record_sk STRING NOT NULL,
  source_offer_id STRING NOT NULL,
  origin_raw STRING NOT NULL,
  destination_raw STRING NOT NULL,
  operator_name_raw STRING NOT NULL,
  transport_type_raw STRING NOT NULL,
  vehicle_type_raw STRING NOT NULL,
  departure_time_raw STRING NOT NULL,
  arrival_time_raw STRING NOT NULL,
  duration_minutes INT NOT NULL,
  price_vnd DECIMAL(18,2) NOT NULL,
  crawl_date_raw STRING NOT NULL,
  crawl_date DATE NOT NULL,
  source_url STRING NOT NULL
) USING iceberg;
-- Logical PK: vexere_offer_sk. crawl_date is observation/crawl date,
-- not an inferred service date. Departure/arrival remain raw local clock text.
