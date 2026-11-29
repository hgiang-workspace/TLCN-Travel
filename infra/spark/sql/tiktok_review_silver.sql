-- DDL dành cho Spark SQL, không chạy trực tiếp trong Trino.
-- Loader phải đặt spark.sql.session.timeZone = UTC.
-- PK/FK dưới đây là quy tắc logic; Iceberg không tự kiểm tra.

CREATE TABLE travel.silver_v2.tiktok_video_reviewed (
    video_sk STRING NOT NULL,
    platform STRING NOT NULL,
    source_video_id STRING NOT NULL,

    content_url STRING NOT NULL,
    description STRING,
    author_raw STRING,
    hashtags ARRAY<STRING>,
    posted_date_raw STRING,

    relevance_status STRING NOT NULL,
    review_basis STRING NOT NULL,
    review_note STRING,
    source_video_verified BOOLEAN NOT NULL,

    keyword_mappings ARRAY<STRUCT<
        keyword_id: STRING,
        keyword_raw: STRING,
        target_province_raw: STRING,
        province_role: STRING,
        evidence_observation_ids: ARRAY<STRING>
    >> NOT NULL,

    observations ARRAY<STRUCT<
        observation_id: STRING,
        source_batch_id: STRING,
        observed_at_utc: TIMESTAMP,
        observed_at_raw: STRING,
        crawl_time_raw: STRING,
        like_count: BIGINT,
        reported_comment_count: BIGINT,
        share_count: BIGINT,
        view_count: BIGINT,
        count_text_raw_json: STRING,
        quality_codes: ARRAY<STRING>,
        collected_comment_count: BIGINT,
        comment_collection_status: STRING,
        comments_completed_at_raw: STRING
    >> NOT NULL,

    silver_build_id STRING NOT NULL,
    bronze_source_record_id STRING NOT NULL,
    bronze_source_row_index BIGINT NOT NULL,
    bronze_batch_id STRING NOT NULL,
    bronze_manifest_key STRING NOT NULL,
    bronze_manifest_sha256 STRING NOT NULL,
    bronze_parquet_key STRING NOT NULL,
    bronze_parquet_sha256 STRING NOT NULL
) USING iceberg;

-- Grain: platform + source_video_id + silver_build_id.
-- Logical PK: video_sk.
-- Snapshot reviewed lưu lần quan sát gần nhất có trong Bronze.
-- Tỉnh trong keyword_mappings chỉ là tỉnh mục tiêu tìm kiếm.


CREATE TABLE travel.silver_v2.tiktok_comment_reviewed (
    comment_sk STRING NOT NULL,
    video_sk STRING NOT NULL,
    platform STRING NOT NULL,
    source_video_id STRING NOT NULL,

    comment_key STRING NOT NULL,
    source_comment_id_raw STRING,
    author_raw STRING,
    comment_text STRING NOT NULL,
    dedup_basis STRING NOT NULL,
    evidence_observation_ids ARRAY<STRING> NOT NULL,

    silver_build_id STRING NOT NULL,
    bronze_source_record_id STRING NOT NULL,
    bronze_source_row_index BIGINT NOT NULL,
    bronze_batch_id STRING NOT NULL,
    bronze_manifest_key STRING NOT NULL,
    bronze_manifest_sha256 STRING NOT NULL,
    bronze_parquet_key STRING NOT NULL,
    bronze_parquet_sha256 STRING NOT NULL
) USING iceberg;

-- Grain: platform + source_video_id + comment_key + silver_build_id.
-- Logical PK: comment_sk.
-- Logical FK: video_sk -> tiktok_video_reviewed.video_sk trong cùng build.
-- source_comment_id_raw giữ NULL khi nguồn không cung cấp.
