CREATE TABLE IF NOT EXISTS travel.gold_v2.tiktok_term_explorer (
    gold_build_id STRING NOT NULL,
    group_id STRING NOT NULL, scope_type STRING NOT NULL,
    target_province_raw STRING NOT NULL, keyword_id STRING, keyword_raw STRING,
    term_sk STRING NOT NULL, term STRING NOT NULL, video_sk STRING NOT NULL,
    comment_count BIGINT NOT NULL,
    total_comment_count BIGINT NOT NULL, total_video_count BIGINT NOT NULL,
    topic_codes ARRAY<STRING> NOT NULL, cloud_eligible BOOLEAN NOT NULL,
    content_url STRING,
    evidence_sample ARRAY<STRUCT<comment_sk: STRING, comment_text: STRING, content_url: STRING>>,
    source_group_build_id STRING NOT NULL, source_group_snapshot_id STRING NOT NULL,
    silver_build_id STRING NOT NULL, video_snapshot_id STRING NOT NULL,
    comment_snapshot_id STRING NOT NULL, topic_version STRING NOT NULL
) USING iceberg
PARTITIONED BY (gold_build_id)
TBLPROPERTIES ('format-version'='2');
