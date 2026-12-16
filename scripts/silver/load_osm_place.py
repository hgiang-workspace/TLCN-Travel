"""Normalize OSM Bronze or atomically commit travel.silver_v2.osm_place."""

import argparse
import json
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from travel_intelligence.ingestion.osm import DEFAULT_RULES, atomic_json, object_store
from travel_intelligence.silver.osm import (
    TARGET,
    build_inputs,
    commit_silver,
    prepare_silver,
    resolve_manifest,
)


def main():
    from scripts.smoke.spark_iceberg_smoke import build_spark

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=["normalize", "commit"], default="commit")
    parser.add_argument("--manifest-key")
    parser.add_argument("--rules", type=Path, default=DEFAULT_RULES)
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=Path(os.getenv("OSM_WORK_DIR", "/var/lib/travel-osm")),
    )
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--fail-before-commit", action="store_true")
    parser.add_argument("--fail-after-commit", action="store_true")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    args.work_dir = args.work_dir.resolve()
    args.rules = args.rules.resolve()
    as_of = args.as_of or datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
    if as_of.tzinfo is None:
        parser.error("--as-of must include a UTC offset")
    os.environ.update(
        SPARK_DRIVER_PORT="0",
        SPARK_BLOCK_MANAGER_PORT="0",
        SPARK_APPLICATION_CORES="1",
        SPARK_EXECUTOR_CORES="1",
        SPARK_EXECUTOR_MEMORY="1g",
    )
    with object_store() as store:
        manifest = resolve_manifest(store, args.manifest_key, as_of, args.rules)
        spark = build_spark()
        spark.sparkContext.setLogLevel("WARN")
        spark.conf.set("spark.sql.shuffle.partitions", "4")
        try:
            receipt = prepare_silver(spark, store, manifest, args.work_dir, args.rules)
            result = {
                "status": receipt["status"],
                "rows_updated": 0,
                "data_version": receipt["silver_build_id"],
            }
            if args.stage == "commit":
                if receipt["build_inputs"] != build_inputs(manifest, args.rules):
                    raise ValueError("OSM normalization inputs changed before commit")
                # Recheck the immutable publication after the Spark read.
                fresh = resolve_manifest(
                    store, manifest["manifest_key"], as_of, args.rules
                )
                if fresh["manifest_sha256"] != manifest["manifest_sha256"]:
                    raise ValueError("OSM Bronze manifest changed before commit")
                incoming = spark.read.parquet(receipt["normalized_path"])
                result = commit_silver(
                    spark,
                    incoming,
                    manifest,
                    receipt,
                    fail_before_commit=args.fail_before_commit,
                    fail_after_commit=args.fail_after_commit,
                )
            report = {
                "stage": args.stage,
                "target": TARGET,
                "as_of": as_of.isoformat(),
                "silver_build_id": receipt["silver_build_id"],
                "manifest_keys": [manifest["manifest_key"]],
                "manifest_sha256": manifest["manifest_sha256"],
                "snapshot_at": manifest["snapshot_at"],
                "row_counts": {"osm_place": receipt["row_count"]},
                "input_row_count": receipt["input_row_count"],
                "rows_filtered_missing_name": receipt["rows_filtered_missing_name"],
                "rows_name_filled": receipt["rows_name_filled"],
                "name_policy": receipt["name_policy"],
                "write_result": result,
            }
            if args.report:
                atomic_json(args.report, report)
            print(json.dumps(report, ensure_ascii=False), flush=True)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
