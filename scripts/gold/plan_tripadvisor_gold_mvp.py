#!/usr/bin/env python3
"""Read-only TripAdvisor Gold MVP planner over exact Silver snapshots."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from travel_intelligence.gold.tripadvisor_mvp import (
    REQUIRED_SILVER_SNAPSHOTS,
    build_gold_frames,
    validate_and_collect,
)


def parse_snapshot(value: str) -> tuple[str, int]:
    table, separator, raw_id = value.partition("=")
    if (
        not separator
        or table not in REQUIRED_SILVER_SNAPSHOTS
        or not raw_id.isdigit()
        or int(raw_id) <= 0
    ):
        raise argparse.ArgumentTypeError(
            "snapshot must be an allowed table=positive_id"
        )
    return table, int(raw_id)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument(
        "--snapshot", action="append", type=parse_snapshot, required=True
    )
    return parser.parse_args()


def main() -> None:
    from scripts.smoke.spark_iceberg_smoke import build_spark

    args = parse_args()
    snapshots = dict(args.snapshot)
    if len(snapshots) != len(args.snapshot):
        raise RuntimeError("duplicate Silver snapshot table binding")
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        build_id, frames = build_gold_frames(spark, snapshots, args.silver_build_id)
        result = validate_and_collect(build_id, frames)
        print(
            json.dumps(
                {
                    "gold_build_id": result.build_id,
                    "payload_hashes": result.payload_hashes,
                    "row_counts": result.row_counts,
                    "silver_build_id": args.silver_build_id,
                    "silver_snapshots": dict(sorted(snapshots.items())),
                    "validations": result.validations,
                    "writes_authorized": False,
                },
                sort_keys=True,
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
