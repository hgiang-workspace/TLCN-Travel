#!/usr/bin/env python3
"""Reusable TripAdvisor Gold MVP builder from explicit Silver Iceberg snapshots.

Default mode is read-only PLAN. INITIAL and RESUME require --execute-writes.
REFRESH is deliberately planning-only: it requires a separately approved
build-qualified target namespace so results are never appended to old facts.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from travel_intelligence.gold.tripadvisor_mvp import (
    GOLD_KEYS,
    REQUIRED_SILVER_SNAPSHOTS,
    build_gold_frames,
    payload_hash,
    validate_and_collect,
)

TABLES = ("dim_place", "fact_place_overview", "fact_place_aspect")


@dataclass(frozen=True)
class ExistingTable:
    state: str
    snapshot_id: int | None


def parse_snapshot(value: str) -> tuple[str, int]:
    table, separator, raw_id = value.partition("=")
    if (
        not separator
        or table not in REQUIRED_SILVER_SNAPSHOTS
        or not raw_id.isdigit()
        or int(raw_id) <= 0
    ):
        raise argparse.ArgumentTypeError("snapshot must be allowed_table=positive_id")
    return table, int(raw_id)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument(
        "--snapshot", action="append", type=parse_snapshot, required=True
    )
    parser.add_argument(
        "--mode", choices=("PLAN", "INITIAL", "RESUME", "REFRESH"), default="PLAN"
    )
    parser.add_argument("--execute-writes", action="store_true")
    return parser.parse_args()


def refresh_namespace(gold_build_id: str) -> str:
    """Safe future-refresh destination; publication remains a separate decision."""
    return f"gold_v2_candidate_{gold_build_id.removeprefix('sha256:')[:12]}"


def classify_existing(
    *, row_count: int, snapshot_ids: set[int], matching_snapshot_id: int | None
) -> ExistingTable:
    if row_count == 0 and not snapshot_ids:
        return ExistingTable("EMPTY", None)
    if len(snapshot_ids) == 1 and matching_snapshot_id in snapshot_ids:
        return ExistingTable("IDENTICAL", matching_snapshot_id)
    return ExistingTable("CONFLICT", None)


def _snapshot_ids(spark: Any, table: str) -> set[int]:
    return {
        int(row.snapshot_id)
        for row in spark.sql(
            f"SELECT snapshot_id FROM travel.gold_v2.{table}.snapshots"
        ).collect()
    }


def _matching_snapshot(
    spark: Any, table: str, snapshot_ids: set[int], result: Any
) -> int | None:
    for snapshot_id in snapshot_ids:
        rows = [
            row.asDict(recursive=True)
            for row in (
                spark.read.option("snapshot-id", snapshot_id)
                .format("iceberg")
                .load(f"travel.gold_v2.{table}")
                .collect()
            )
        ]
        if (
            len(rows) == result.row_counts[table]
            and payload_hash(rows, GOLD_KEYS[table]) == result.payload_hashes[table]
            and all(row.get("gold_build_id") == result.build_id for row in rows)
        ):
            return snapshot_id
    return None


def inspect_targets(spark: Any, result: Any) -> Mapping[str, ExistingTable]:
    namespaces = {
        row.namespace for row in spark.sql("SHOW NAMESPACES IN travel").collect()
    }
    if "gold_v2" not in namespaces:
        raise RuntimeError("travel.gold_v2 is not provisioned")
    tables = {
        row.tableName for row in spark.sql("SHOW TABLES IN travel.gold_v2").collect()
    }
    if not set(TABLES) <= tables:
        raise RuntimeError("required Gold MVP tables are not provisioned")
    states = {}
    for table in TABLES:
        snapshots = _snapshot_ids(spark, table)
        states[table] = classify_existing(
            row_count=spark.table(f"travel.gold_v2.{table}").count(),
            snapshot_ids=snapshots,
            matching_snapshot_id=_matching_snapshot(spark, table, snapshots, result),
        )
    return states


def main() -> None:
    from scripts.smoke.spark_iceberg_smoke import build_spark

    args = parse_args()
    snapshots = dict(args.snapshot)
    if len(snapshots) != len(args.snapshot):
        raise RuntimeError("duplicate Silver snapshot binding")
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    committed: dict[str, int] = {}
    try:
        build_id, frames = build_gold_frames(spark, snapshots, args.silver_build_id)
        result = validate_and_collect(build_id, frames)
        states = inspect_targets(spark, result)
        plan = {
            "gold_build_id": build_id,
            "mode": args.mode,
            "payload_hashes": {table: result.payload_hashes[table] for table in TABLES},
            "row_counts": {table: result.row_counts[table] for table in TABLES},
            "silver_build_id": args.silver_build_id,
            "silver_snapshots": dict(sorted(snapshots.items())),
            "target_state": {
                table: {"state": item.state, "snapshot_id": item.snapshot_id}
                for table, item in states.items()
            },
            "refresh_strategy": {
                "mode": "build_qualified_namespace",
                "namespace": refresh_namespace(build_id),
                "note": (
                    "create/populate separately; never append a new input set "
                    "to gold_v2"
                ),
            },
        }
        if args.mode == "REFRESH":
            print(json.dumps({**plan, "writes_authorized": False}, sort_keys=True))
            return
        if args.mode == "PLAN" or not args.execute_writes:
            print(json.dumps({**plan, "writes_authorized": False}, sort_keys=True))
            return
        if args.mode == "INITIAL" and any(
            item.state != "EMPTY" for item in states.values()
        ):
            raise RuntimeError("INITIAL requires all Gold tables to be empty")
        if args.mode == "RESUME" and any(
            item.state == "CONFLICT" for item in states.values()
        ):
            raise RuntimeError("RESUME found a non-identical Gold table")
        for table in TABLES:
            if states[table].state == "IDENTICAL":
                committed[table] = int(states[table].snapshot_id)
                continue
            before = _snapshot_ids(spark, table)
            frames[table].writeTo(f"travel.gold_v2.{table}").append()
            created = _snapshot_ids(spark, table) - before
            if len(created) != 1:
                raise RuntimeError(f"expected exactly one snapshot for {table}")
            committed[table] = created.pop()
        verified = {}
        for table in TABLES:
            if (
                _matching_snapshot(spark, table, {committed[table]}, result)
                != committed[table]
            ):
                raise RuntimeError(f"Gold snapshot validation failed for {table}")
            verified[table] = committed[table]
        print(
            json.dumps(
                {**plan, "snapshot_ids": verified, "state": "VERIFIED"}, sort_keys=True
            )
        )
    except Exception:
        print(
            json.dumps({"snapshot_ids": committed, "state": "PARTIAL"}, sort_keys=True)
        )
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
