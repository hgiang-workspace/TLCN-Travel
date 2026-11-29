CREATE TABLE travel.silver_v2.vexere_offer (
    observation_sk STRING NOT NULL,
    source_row_index BIGINT NOT NULL,
    record_sha256 STRING NOT NULL,
    status STRING NOT NULL,
    review_method STRING NOT NULL,
    basis STRING NOT NULL,
    pickup_raw STRING,
    dropoff_raw STRING,
    screening_note STRING,
    crosswalk_sha256 STRING,
    crosswalk_geography_version STRING,
    crosswalk_mapping_ids ARRAY<STRING>,
    crosswalk_evidence ARRAY<STRUCT<
        mapping_id: STRING,
        source_id: STRING,
        source_url: STRING
    >>,
    silver_build_id STRING NOT NULL,
    bronze_batch_id STRING NOT NULL,
    bronze_manifest_key STRING NOT NULL,
    bronze_parquet_sha256 STRING NOT NULL
) USING iceberg;
