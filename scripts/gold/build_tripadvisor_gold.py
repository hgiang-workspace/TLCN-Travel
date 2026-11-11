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
    reason: str | None = None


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
    *,
    row_count: int,
    current_snapshot_id: int | None,
    matching_snapshot_id: int | None,
) -> ExistingTable:
    if row_count == 0 and current_snapshot_id is None:
        return ExistingTable("EMPTY", None)
    if current_snapshot_id is not None and matching_snapshot_id == current_snapshot_id:
        return ExistingTable("IDENTICAL", current_snapshot_id)
    return ExistingTable("CONFLICT", current_snapshot_id, "PAYLOAD_OR_BUILD_MISMATCH")


def _current_snapshot_id(spark: Any, table: str) -> int | None:
    qualified = f"travel.gold_v2.{table}"
    spark.catalog.refreshTable(qualified)
    refs = spark.sql(
        f"SELECT snapshot_id FROM {qualified}.refs WHERE name = 'main'"
    ).collect()
    if len(refs) > 1 or (refs and refs[0].snapshot_id is None):
        raise RuntimeError(f"ambiguous main snapshot for {table}")
    if refs:
        return int(refs[0].snapshot_id)
    # A missing main ref must not turn historical data into an EMPTY target.
    if spark.sql(f"SELECT snapshot_id FROM {qualified}.snapshots LIMIT 1").collect():
        raise RuntimeError(f"main snapshot unavailable for nonempty history: {table}")
    return None


def _rows_at(spark: Any, table: str, snapshot_id: int | None) -> list[dict]:
    qualified = f"travel.gold_v2.{table}"
    current = spark.table(qualified)
    if snapshot_id is None:
        rows = current.collect()
        if rows:
            raise RuntimeError(f"rows exist without a main snapshot: {table}")
        return []
    # Schema evolution does not necessarily create a data snapshot. Read pinned
    # data through the CURRENT table schema; do not resurrect dropped columns.
    frame = (
        spark.read.option("snapshot-id", snapshot_id).format("iceberg").load(qualified)
    )
    return [
        row.asDict(recursive=True) for row in frame.select(*current.columns).collect()
    ]


def _mismatch(table: str, rows: list[dict], result: Any) -> str | None:
    if len(rows) != result.row_counts[table]:
        return "ROW_COUNT_MISMATCH"
    if table != "dim_place" and any(
        row.get("gold_build_id") != result.build_id for row in rows
    ):
        return "BUILD_ID_MISMATCH"
    if payload_hash(rows, GOLD_KEYS[table]) != result.payload_hashes[table]:
        return "PAYLOAD_MISMATCH"
    return None


def _matching_snapshot(
    spark: Any, table: str, snapshot_id: int, result: Any
) -> int | None:
    return (
        snapshot_id
        if _mismatch(table, _rows_at(spark, table, snapshot_id), result) is None
        else None
    )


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
        current = _current_snapshot_id(spark, table)
        rows = _rows_at(spark, table, current)
        reason = _mismatch(table, rows, result) if current is not None else None
        item = classify_existing(
            row_count=len(rows),
            current_snapshot_id=current,
            matching_snapshot_id=current if reason is None else None,
        )
        states[table] = ExistingTable(item.state, current, reason)
        if _current_snapshot_id(spark, table) != current:
            raise RuntimeError(f"main snapshot changed during inspection: {table}")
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
    selected: dict[str, int] = {}
    before: dict[str, int | None] = {}
    attempted: set[str] = set()
    result = None
    try:
        build_id, frames = build_gold_frames(spark, snapshots, args.silver_build_id)
        result = validate_and_collect(build_id, frames)
        states = inspect_targets(spark, result)
        before = {table: item.snapshot_id for table, item in states.items()}
        plan = {
            "gold_build_id": build_id,
            "mode": args.mode,
            "payload_hashes": {table: result.payload_hashes[table] for table in TABLES},
            "row_counts": {table: result.row_counts[table] for table in TABLES},
            "silver_build_id": args.silver_build_id,
            "silver_snapshots": dict(sorted(snapshots.items())),
            "target_state": {
                table: {
                    "state": item.state,
                    "snapshot_id": item.snapshot_id,
                    "reason": item.reason,
                }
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
            if _current_snapshot_id(spark, table) != before[table]:
                raise RuntimeError(f"main snapshot changed before execution: {table}")
        for table in TABLES:
            if _current_snapshot_id(spark, table) != before[table]:
                raise RuntimeError(f"main snapshot changed before append/skip: {table}")
            if states[table].state == "IDENTICAL":
                selected[table] = int(states[table].snapshot_id)
                continue
            attempted.add(table)
            frames[table].writeTo(f"travel.gold_v2.{table}").append()
            after = _current_snapshot_id(spark, table)
            if after is None or after == before[table]:
                raise RuntimeError(f"no new main snapshot observable for {table}")
            committed[table] = after
            selected[table] = after
        verified = {}
        for table in TABLES:
            if (
                _matching_snapshot(spark, table, selected[table], result)
                != selected[table]
            ):
                raise RuntimeError(f"Gold snapshot validation failed for {table}")
            if _current_snapshot_id(spark, table) != selected[table]:
                raise RuntimeError(f"main snapshot changed during validation: {table}")
            verified[table] = selected[table]
        print(
            json.dumps(
                {
                    **plan,
                    "snapshot_ids": verified,
                    "committed_snapshot_ids": committed,
                    "writes_authorized": True,
                    "state": "VERIFIED",
                },
                sort_keys=True,
            )
        )
    except BaseException as error:
        observed = {}
        read_errors = {}
        for table in TABLES:
            try:
                observed[table] = _current_snapshot_id(spark, table)
            except Exception as metadata_error:
                observed[table] = committed.get(table)
                read_errors[table] = type(metadata_error).__name__
        # An append may commit and then raise (or fail before ID capture). Only
        # attribute its newly observed snapshot when pinned candidate validation
        # supplies evidence; an unrelated or unreadable pointer is NOT proof.
        for table in attempted - committed.keys():
            current = observed[table]
            if current is None or current == before.get(table) or result is None:
                continue
            try:
                if _matching_snapshot(spark, table, current, result) == current:
                    committed[table] = current
            except Exception as verification_error:
                read_errors[table] = type(verification_error).__name__
        unknown = sorted(attempted - committed.keys())
        state = (
            "COMMIT_UNKNOWN"
            if unknown
            else ("PARTIAL" if committed else "PRE_WRITE_FAILED")
        )
        print(
            json.dumps(
                {
                    "snapshot_ids": observed,
                    "committed_snapshot_ids": committed,
                    "before_snapshot_ids": before,
                    "attempted_tables": sorted(attempted),
                    "unknown_commit_tables": unknown,
                    "snapshot_read_errors": read_errors,
                    "state": state,
                    "verification_state": "UNVERIFIED",
                    "failure_type": type(error).__name__,
                },
                sort_keys=True,
            )
        )
        raise
    finally:
        unwinding = sys.exc_info()[0] is not None
        try:
            spark.stop()
        except Exception:
            if not unwinding:
                raise


if __name__ == "__main__":
    main()
