CREATE TABLE IF NOT EXISTS travel.gold_v2.fact_tiktok_comment_term (
    term_sk STRING NOT NULL,
    gold_build_id STRING NOT NULL,
    term STRING NOT NULL,

    comment_count BIGINT NOT NULL,
    video_count BIGINT NOT NULL,
    total_comment_count BIGINT NOT NULL,
    cloud_eligible BOOLEAN NOT NULL,

    silver_build_id STRING NOT NULL,
    silver_snapshot_id BIGINT NOT NULL,
    processor_sha256 STRING NOT NULL,
    tokenizer_version STRING NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);