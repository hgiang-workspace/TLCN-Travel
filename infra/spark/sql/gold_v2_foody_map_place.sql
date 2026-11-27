CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_tiktok_group_comment_term (
    term_sk STRING NOT NULL,
    gold_build_id STRING NOT NULL,

    group_id STRING NOT NULL,
    scope_type STRING NOT NULL,
    target_province_raw STRING NOT NULL,
    keyword_id STRING,
    keyword_raw STRING,
    term STRING NOT NULL,

    comment_count BIGINT NOT NULL,
    video_count BIGINT NOT NULL,
    total_comment_count BIGINT NOT NULL,
    total_video_count BIGINT NOT NULL,
    cloud_eligible BOOLEAN NOT NULL,

    evidence_sample ARRAY<STRUCT<
        comment_sk: STRING,
        video_sk: STRING,
        comment_text: STRING,
        content_url: STRING
    >> NOT NULL,

    silver_build_id STRING NOT NULL,
    video_snapshot_id BIGINT NOT NULL,
    comment_snapshot_id BIGINT NOT NULL,
    processor_sha256 STRING NOT NULL,
    tokenizer_version STRING NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);