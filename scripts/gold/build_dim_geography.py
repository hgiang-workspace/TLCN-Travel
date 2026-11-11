#!/usr/bin/env python3
"""Create/load the flat travel-geography SCD2 dimension in Gold v2."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.gold.geography import (
    DIM_GEOGRAPHY_COLUMNS,
    plan_scd2,
    transition_rows,
    utc_timestamp,
    validate_scd2,
)
from travel_intelligence.silver.province import load_travel_geography_taxonomy

TABLE = "travel.gold_v2.dim_geography"
DDL = """
CREATE TABLE travel.gold_v2.dim_geography (
  geography_sk BIGINT NOT NULL,
  geo_id STRING NOT NULL,
  geo_name STRING NOT NULL,
  geo_kind STRING NOT NULL,
  effective_from_utc TIMESTAMP NOT NULL,
  effective_to_utc TIMESTAMP,
  is_current BOOLEAN NOT NULL
) USING iceberg
"""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--taxonomy",
        default="configs/geography/province_aliases.yaml",
    )
    parser.add_argument("--effective-at", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    return parser.parse_args()


def parse_timestamp(value: str) -> datetime:
    """Parse an explicit UTC timestamp without discarding its timezone evidence.

    ``plan_scd2`` validates that callers supplied a UTC-aware instant, then converts
    it to Spark's timezone-naive TIMESTAMP representation at the write boundary.
    """
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    utc_timestamp(parsed)
    return parsed


def _schema_matches(spark: Any) -> bool:
    schema = spark.table(TABLE).schema
    actual = tuple((field.name, field.dataType.simpleString()) for field in schema)
    expected = (
        ("geography_sk", "bigint"),
        ("geo_id", "string"),
        ("geo_name", "string"),
        ("geo_kind", "string"),
        ("effective_from_utc", "timestamp"),
        ("effective_to_utc", "timestamp"),
        ("is_current", "boolean"),
    )
    return actual == expected


def _snapshot_ids(spark: Any) -> set[int]:
    return {
        int(row.snapshot_id)
        for row in spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots").collect()
    }


def _current_snapshot_id(spark: Any) -> int:
    # The main reference is the current pointer; numeric snapshot IDs are not
    # chronological and the pointer may have been rolled back.
    rows = spark.sql(
        f"SELECT snapshot_id FROM {TABLE}.refs WHERE name = 'main'"
    ).collect()
    if len(rows) != 1 or rows[0].snapshot_id is None:
        raise RuntimeError("current geography snapshot is unavailable")
    return int(rows[0].snapshot_id)


def _rows(spark: Any) -> tuple[dict[str, Any], ...]:
    return tuple(row.asDict(recursive=True) for row in spark.table(TABLE).collect())


def _write_transition(spark: Any, rows: tuple[dict[str, Any], ...]) -> None:
    if not rows:
        return
    schema = spark.table(TABLE).schema
    frame = spark.createDataFrame(list(rows), schema=schema)
    frame.createOrReplaceTempView("dim_geography_transition")
    assignments = ", ".join(f"t.{name} = s.{name}" for name in DIM_GEOGRAPHY_COLUMNS)
    columns = ", ".join(DIM_GEOGRAPHY_COLUMNS)
    values = ", ".join(f"s.{name}" for name in DIM_GEOGRAPHY_COLUMNS)
    spark.sql(
        f"MERGE INTO {TABLE} t USING dim_geography_transition s "
        "ON t.geography_sk = s.geography_sk "
        f"WHEN MATCHED THEN UPDATE SET {assignments} "
        f"WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({values})"
    )


def _verify(spark: Any, snapshot_id: int) -> dict[str, int]:
    rows = [
        row.asDict(recursive=True)
        for row in spark.read.option("snapshot-id", snapshot_id)
        .format("iceberg")
        .load(TABLE)
        .collect()
    ]
    validate_scd2(rows)
    counts = {
        "total_rows": len(rows),
        "current_rows": sum(bool(row["is_current"]) for row in rows),
        "historical_rows": sum(not bool(row["is_current"]) for row in rows),
        "distinct_geo_id": len({row["geo_id"] for row in rows}),
        "duplicate_current_geo_id": len(
            [
                geo_id
                for geo_id in {row["geo_id"] for row in rows}
                if sum(
                    row["geo_id"] == geo_id and bool(row["is_current"]) for row in rows
                )
                > 1
            ]
        ),
    }
    required = {
        "vn-travel-geo:phu-quoc",
        "vn-travel-geo:vung-tau",
        "vn-travel-geo:ho-chi-minh",
        "vn-travel-geo:thua-thien-hue",
    }
    observed = {str(row["geo_id"]) for row in rows}
    if not required <= observed:
        raise RuntimeError("required travel geographies are missing")
    return counts


def _verify_trino(
    snapshot_id: int,
    expected_counts: dict[str, int],
    expected_current_ids: set[str],
) -> dict[str, int]:
    database = TrinoDatabase(ApiSettings.from_env())
    rows = database.fetch_all(
        f"SELECT {', '.join(DIM_GEOGRAPHY_COLUMNS)} FROM {TABLE} FOR VERSION AS OF ?",
        (snapshot_id,),
    )
    # Geography is a small dimension. Reuse the same complete SCD2 checks as
    # Spark, including key uniqueness, interval validity/overlap and current flags.
    # Historical versions are validated and counted, never filtered or discarded.
    validate_scd2(rows)
    current_ids = {str(row["geo_id"]) for row in rows if row["is_current"]}
    required = {
        "vn-travel-geo:phu-quoc",
        "vn-travel-geo:vung-tau",
        "vn-travel-geo:ho-chi-minh",
        "vn-travel-geo:thua-thien-hue",
    }
    result = {
        "total_rows": len(rows),
        "current_rows": sum(bool(row["is_current"]) for row in rows),
        "distinct_geo_id": len({row["geo_id"] for row in rows}),
        "required_nodes": len(current_ids & required),
    }
    if (
        current_ids != expected_current_ids
        or not required <= current_ids
        or any(
            result[key] != expected_counts[key]
            for key in ("total_rows", "current_rows", "distinct_geo_id")
        )
        or result["total_rows"] - result["current_rows"]
        != expected_counts["historical_rows"]
    ):
        raise RuntimeError("Trino geography verification failed")
    return result


def main() -> None:
    from scripts.smoke.spark_iceberg_smoke import build_spark

    args = parse_args()
    taxonomy = load_travel_geography_taxonomy(args.taxonomy)
    effective_at = parse_timestamp(args.effective_at)
    if len(taxonomy.geographies) != 64:
        raise RuntimeError("approved taxonomy must contain exactly 64 nodes")
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    committed_snapshot: int | None = None
    try:
        exists = spark.catalog.tableExists(TABLE)
        if exists and not _schema_matches(spark):
            raise RuntimeError("existing dim_geography schema conflicts with contract")
        existing = _rows(spark) if exists else ()
        plan = plan_scd2(existing, taxonomy, effective_at=effective_at)
        preflight = {
            "table": TABLE,
            "taxonomy_version": taxonomy.version,
            "taxonomy_fingerprint": taxonomy.fingerprint,
            "existing_row_count": len(existing),
            "status": plan.status,
            "insert_count": len(plan.inserts),
            "close_count": len(plan.closes),
            "writes_authorized": args.execute_writes,
        }
        if not args.execute_writes:
            preflight["current_snapshot_id"] = (
                _current_snapshot_id(spark) if exists else None
            )
            print(json.dumps(preflight, sort_keys=True))
            return
        if not exists:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS travel.gold_v2")
            spark.sql(DDL)
        before = _snapshot_ids(spark)
        _write_transition(spark, tuple(dict(row) for row in transition_rows(plan)))
        after = _snapshot_ids(spark)
        created = after - before
        if plan.status == "SKIP_IDENTICAL":
            if created:
                raise RuntimeError("identical rerun unexpectedly created a snapshot")
            if not after:
                raise RuntimeError("identical rerun requires an existing snapshot")
            committed_snapshot = _current_snapshot_id(spark)
            if committed_snapshot not in after:
                raise RuntimeError(
                    "current geography snapshot changed during verification"
                )
        else:
            if len(created) != 1:
                raise RuntimeError(
                    "SCD2 transition did not create exactly one snapshot"
                )
            committed_snapshot = created.pop()
        verified = _verify(spark, committed_snapshot)
        trino = _verify_trino(
            committed_snapshot,
            verified,
            {row.geo_id for row in taxonomy.geographies},
        )
        print(
            json.dumps(
                {
                    **preflight,
                    "snapshot_id": committed_snapshot,
                    "spark": verified,
                    "trino": trino,
                    "state": "VERIFIED",
                },
                sort_keys=True,
                default=str,
            )
        )
    except Exception:
        print(
            json.dumps(
                {"snapshot_id": committed_snapshot, "state": "PARTIAL"},
                sort_keys=True,
            )
        )
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
