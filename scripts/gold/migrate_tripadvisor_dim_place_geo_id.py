#!/usr/bin/env python3
"""Stage-one, fail-closed migration of Gold ``dim_place.geo_id``.

The temporary compatibility schema keeps old columns so the API may remain
pinned to its existing Gold snapshot.  A later approved cutover can remove
them and adopt the final eight-column dimension contract.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.gold.tripadvisor_mvp import build_dim_place_geo_projection
from travel_intelligence.silver.province import load_travel_geography_taxonomy

DIM_PLACE = "travel.gold_v2.dim_place"
DIM_GEO = "travel.gold_v2.dim_geography"
OLD_COLUMNS = (
    "place_id",
    "source_id",
    "place_name",
    "place_type_raw",
    "address_raw",
    "province_raw",
    "district_raw",
    "latitude",
    "longitude",
    "resolved_geo_id",
    "geo_mapping_status",
    "silver_source_place_snapshot_id",
    "gold_build_id",
)
FINAL_COLUMNS = (
    "place_id",
    "source_id",
    "place_name",
    "place_type_raw",
    "address_raw",
    "latitude",
    "longitude",
    "geo_id",
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument("--source-place-snapshot", type=int, required=True)
    parser.add_argument("--geography-snapshot", type=int, required=True)
    parser.add_argument("--execute-writes", action="store_true")
    return parser.parse_args()


def _snapshot_ids(spark: Any, table: str) -> set[int]:
    return {
        int(row.snapshot_id)
        for row in spark.sql(f"SELECT snapshot_id FROM {table}.snapshots").collect()
    }


def _columns(spark: Any) -> tuple[str, ...]:
    return tuple(field.name for field in spark.table(DIM_PLACE).schema)


def _validate_projection(
    spark: Any, frame: Any, geography_snapshot: int
) -> dict[str, int]:
    if frame.count() != frame.select("place_id").distinct().count():
        raise RuntimeError("source-place projection has duplicate place_id")
    if frame.filter("geo_id IS NOT NULL").count() != frame.join(
        spark.read.option("snapshot-id", geography_snapshot)
        .format("iceberg")
        .load(DIM_GEO)
        .filter("is_current"),
        "geo_id",
        "left_semi",
    ).filter("geo_id IS NOT NULL").count():
        raise RuntimeError("projected geo_id is absent from pinned dim_geography")
    return {
        "projected_rows": frame.count(),
        "resolved_rows": frame.filter("geo_id IS NOT NULL").count(),
        "unresolved_rows": frame.filter("geo_id IS NULL").count(),
    }


def _existing_state(spark: Any, frame: Any) -> str:
    columns = _columns(spark)
    if columns == OLD_COLUMNS:
        return "MIGRATE"
    if columns == FINAL_COLUMNS:
        pass
    elif columns != (*OLD_COLUMNS, "geo_id"):
        raise RuntimeError("dim_place schema conflicts with stage-one migration")
    mismatches = (
        spark.table(DIM_PLACE)
        .select("place_id", "geo_id")
        .alias("target")
        .join(frame.alias("source"), "place_id", "full")
        .filter(
            "target.place_id IS NULL OR source.place_id IS NULL "
            "OR NOT (target.geo_id <=> source.geo_id)"
        )
        .count()
    )
    return "SKIP_IDENTICAL" if mismatches == 0 else "MIGRATE"


def _verify_trino(
    snapshot_id: int, geography_snapshot: int, expected: dict[str, int]
) -> dict[str, int]:
    database = TrinoDatabase(ApiSettings.from_env())
    rows = database.fetch_all(
        f"""SELECT count(*) AS total_rows,
                   count_if(p.geo_id IS NOT NULL) AS resolved_rows,
                   count_if(p.geo_id IS NULL) AS unresolved_rows,
                   count(*) - count(DISTINCT place_id) AS duplicate_place_ids,
                   count_if(g.geo_id IS NULL AND p.geo_id IS NOT NULL) AS fk_violations
            FROM {DIM_PLACE} FOR VERSION AS OF ? p
            LEFT JOIN {DIM_GEO} FOR VERSION AS OF ? g
              ON p.geo_id = g.geo_id AND g.is_current""",
        (snapshot_id, geography_snapshot),
    )
    if len(rows) != 1:
        raise RuntimeError("Trino verification returned no result")
    result = {key: int(value) for key, value in rows[0].items()}
    if result != {
        "total_rows": expected["projected_rows"],
        "resolved_rows": expected["resolved_rows"],
        "unresolved_rows": expected["unresolved_rows"],
        "duplicate_place_ids": 0,
        "fk_violations": 0,
    }:
        raise RuntimeError("Trino geography migration verification failed")
    return result


def main() -> None:
    from scripts.smoke.spark_iceberg_smoke import build_spark

    args = parse_args()
    if args.source_place_snapshot <= 0 or args.geography_snapshot <= 0:
        raise ValueError("snapshot IDs must be positive")
    taxonomy = load_travel_geography_taxonomy()
    if len(taxonomy.geographies) != 64:
        raise RuntimeError("approved geography taxonomy must have 64 nodes")
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    committed_snapshot: int | None = None
    try:
        if not (
            spark.catalog.tableExists(DIM_PLACE)
            and spark.catalog.tableExists(DIM_GEO)
        ):
            raise RuntimeError("required Gold dimensions are missing")
        if args.source_place_snapshot not in _snapshot_ids(
            spark, "travel.silver_v2.source_place"
        ):
            raise RuntimeError("pinned Silver source_place snapshot is not queryable")
        if args.geography_snapshot not in _snapshot_ids(spark, DIM_GEO):
            raise RuntimeError("pinned dim_geography snapshot is not queryable")
        projection = build_dim_place_geo_projection(
            spark,
            source_place_snapshot_id=args.source_place_snapshot,
            silver_build_id=args.silver_build_id,
        )
        metrics = _validate_projection(spark, projection, args.geography_snapshot)
        target_ids = spark.table(DIM_PLACE).select("place_id")
        source_ids = projection.select("place_id")
        if (
            target_ids.count() != projection.count()
            or target_ids.join(source_ids, "place_id", "left_anti").count()
            or source_ids.join(target_ids, "place_id", "left_anti").count()
        ):
            raise RuntimeError("dim_place and pinned Silver place identities differ")
        state = _existing_state(spark, projection)
        plan = {
            "state": state,
            "source_place_snapshot": args.source_place_snapshot,
            "geography_snapshot": args.geography_snapshot,
            "taxonomy_fingerprint": taxonomy.fingerprint,
            **metrics,
            "writes_authorized": args.execute_writes,
        }
        if not args.execute_writes:
            print(json.dumps(plan, sort_keys=True))
            return
        if "geo_id" not in _columns(spark):
            spark.sql(f"ALTER TABLE {DIM_PLACE} ADD COLUMN geo_id STRING")
        before = _snapshot_ids(spark, DIM_PLACE)
        if state == "MIGRATE":
            projection.createOrReplaceTempView("dim_place_geo_projection")
            spark.sql(
                f"MERGE INTO {DIM_PLACE} p USING dim_place_geo_projection s "
                "ON p.place_id = s.place_id "
                "WHEN MATCHED THEN UPDATE SET geo_id = s.geo_id"
            )
        after = _snapshot_ids(spark, DIM_PLACE)
        created = after - before
        if state == "SKIP_IDENTICAL":
            if created:
                raise RuntimeError("identical rerun unexpectedly created a snapshot")
            committed_snapshot = max(after)
        else:
            if len(created) != 1:
                raise RuntimeError(
                    "migration did not produce exactly one data snapshot"
                )
            committed_snapshot = created.pop()
        trino = _verify_trino(
            committed_snapshot, args.geography_snapshot, metrics
        )
        print(
            json.dumps(
                {**plan, "snapshot_id": committed_snapshot, "trino": trino},
                sort_keys=True,
            )
        )
    except Exception:
        print(json.dumps({"snapshot_id": committed_snapshot, "state": "PARTIAL"}))
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
