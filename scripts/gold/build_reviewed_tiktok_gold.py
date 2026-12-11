"""Build the TikTok reviewed-video fact and keyword bridge from pinned Silver."""

import argparse
import hashlib
import json
import re
from pathlib import Path

from pyspark.sql import functions as F

from scripts.gold.build_google_trends_gold import write_gold_build
from scripts.silver.commit_weather import signature
from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.gold import tiktok_video
from travel_intelligence.gold.tiktok_video import (
    BRIDGE_SCHEMA,
    BRIDGE_TABLE,
    FACT_SCHEMA,
    FACT_TABLE,
    VIDEO_SOURCE,
    project_videos,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-snapshot-id", required=True, type=int)
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
    args = parser.parse_args()
    if not 0 < args.silver_snapshot_id <= 2**63 - 1:
        parser.error("--silver-snapshot-id must be a positive BIGINT")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", args.silver_build_id):
        parser.error("Invalid --silver-build-id")

    inputs = {
        "contract_version": "reviewed-video-gold-v2",
        "source": VIDEO_SOURCE,
        "silver_snapshot_id": str(args.silver_snapshot_id),
        "silver_build_id": args.silver_build_id,
        "builder_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "projection_sha256": hashlib.sha256(Path(tiktok_video.__file__).read_bytes()).hexdigest(),
        "writer_sha256": hashlib.sha256(
            Path(write_gold_build.__code__.co_filename).read_bytes()
        ).hexdigest(),
    }
    build = "sha256:" + hashlib.sha256(
        json.dumps(inputs, sort_keys=True).encode()
    ).hexdigest()
    if args.expected_build_id is not None and args.expected_build_id != build:
        raise ValueError("Gold build ID differs from expected build")

    spark = build_spark()
    try:
        spark.sparkContext.setLogLevel("WARN")
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        source = (
            spark.read.format("iceberg")
            .option("snapshot-id", inputs["silver_snapshot_id"])
            .load(VIDEO_SOURCE)
            .where(F.col("silver_build_id") == args.silver_build_id)
        )
        facts, links, labels = project_videos(
            [row.asDict(recursive=True) for row in source.collect()],
            build,
            silver_build=args.silver_build_id,
            silver_snapshot=args.silver_snapshot_id,
        )
        if not facts or not links:
            raise ValueError("Expected reviewed TikTok videos and keyword links")

        frames = {}
        counts = {}
        writes = {}
        table_inputs = {
            FACT_TABLE: (facts, FACT_SCHEMA),
            BRIDGE_TABLE: (links, BRIDGE_SCHEMA),
        }
        for table, (rows, schema) in table_inputs.items():
            partitions = max(1, (len(rows) + 1999) // 2000)
            frame = spark.createDataFrame(
                spark.sparkContext.parallelize(rows, partitions), schema=schema
            ).cache()
            counts[table] = frame.count()
            if counts[table] != len(rows):
                raise ValueError(f"Projection count mismatch for {table}")
            if spark.catalog.tableExists(table):
                if signature(spark.table(table).schema) != signature(frame.schema):
                    raise ValueError(f"Existing {table} schema differs")
            frames[table] = frame
        if args.execute_writes:
            for table, frame in frames.items():
                schema = table_inputs[table][1]
                ddl = f"""CREATE TABLE {table} ({schema}) USING iceberg
                    TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')"""
                writes[table] = write_gold_build(
                    spark, table, ddl, frame.schema, frame, build, counts[table],
                )
        print(json.dumps({
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "gold_build_id": build,
            "build_inputs": inputs,
            "row_counts": counts,
            "write_results": writes,
            "relevance_counts": labels,
            "complete_videos": sum(f["total_engagement"] is not None for f in facts),
        }), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
