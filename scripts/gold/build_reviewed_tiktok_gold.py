"""Build a new reviewed video release; never overwrite the previous Gold tables."""

import argparse
import hashlib
import json

from travel_intelligence.gold.tiktok_video import (
    BRIDGE_SCHEMA,
    BRIDGE_TABLE,
    FACT_SCHEMA,
    FACT_TABLE,
    SILVER_BUILD,
    SILVER_SNAPSHOT,
    project_videos,
)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
    args = parser.parse_args()
    build = (
        "sha256:"
        + hashlib.sha256(
            json.dumps(
                {
                    "projection": "reviewed-video-v1",
                    "silver_build": SILVER_BUILD,
                    "silver_snapshot": SILVER_SNAPSHOT,
                    "schemas": [FACT_SCHEMA, BRIDGE_SCHEMA],
                },
                sort_keys=True,
            ).encode()
        ).hexdigest()
    )
    if args.execute_writes and args.expected_build_id != build:
        parser.error("Writes require the exact PLAN --expected-build-id")
    from scripts.smoke.spark_iceberg_smoke import build_spark

    spark = build_spark()
    try:
        spark.sparkContext.setLogLevel("WARN")
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        source = (
            spark.read.format("iceberg")
            .option("snapshot-id", str(SILVER_SNAPSHOT))
            .load("travel.silver_v2.tiktok_video")
            .where(f"silver_build_id = '{SILVER_BUILD}'")
        )
        facts, links, labels = project_videos(
            [r.asDict(recursive=True) for r in source.collect()], build
        )
        if len(facts) != 3089 or len(links) != 3148:
            raise ValueError("Pinned Silver counts differ from reviewed release")
        frames = {
            FACT_TABLE: spark.createDataFrame(facts, schema=FACT_SCHEMA),
            BRIDGE_TABLE: spark.createDataFrame(links, schema=BRIDGE_SCHEMA),
        }
        report = {
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "gold_build_id": build,
            "silver_build_id": SILVER_BUILD,
            "silver_snapshot": SILVER_SNAPSHOT,
            "row_counts": {FACT_TABLE: len(facts), BRIDGE_TABLE: len(links)},
            "relevance_counts": labels,
            "complete_videos": sum(f["total_engagement"] is not None for f in facts),
            "api_pins_changed": False,
        }
        # Count/check every frame before publishing any table.
        for table, frame in frames.items():
            if frame.count() != report["row_counts"][table]:
                raise ValueError("Projection count mismatch")
        if args.execute_writes:
            if any(spark.catalog.tableExists(t) for t in frames):
                raise RuntimeError("Candidate table exists; stop, do not overwrite")
            committed = {}
            for table, frame in frames.items():
                frame.writeTo(table).using("iceberg").create()
                snapshot = int(
                    spark.sql(
                        f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'"
                    ).first()["snapshot_id"]
                )
                committed[table] = snapshot
                readback = (
                    spark.read.format("iceberg")
                    .option("snapshot-id", str(snapshot))
                    .load(table)
                )
                if (
                    frame.exceptAll(readback).limit(1).count()
                    or readback.exceptAll(frame).limit(1).count()
                ):
                    raise RuntimeError(
                        f"Readback mismatch; do not publish pins: {committed}"
                    )
            report["gold_snapshots"] = committed
            report["status"] = "written_and_spark_verified"
        print(json.dumps(report, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
