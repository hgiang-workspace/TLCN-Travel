#!/usr/bin/env python3
"""Find explainable matches and materialize canonical Silver places."""

import argparse
import json
import os
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

from scripts.silver.commit_weather import table_write_lock  # noqa: E402
from scripts.silver.load_places import write_table  # noqa: E402
from scripts.smoke.spark_iceberg_smoke import build_spark  # noqa: E402
from travel_intelligence.common.configuration import load_yaml  # noqa: E402
from travel_intelligence.silver.place_matching import evaluate, generate_candidates  # noqa: E402
from travel_intelligence.silver.place_resolution import (  # noqa: E402
    build_records,
    manual_decisions,
    prune_removed_osm,
    resolve,
)

DDL = ROOT / "infra/spark/sql/silver_v2_place_resolution.sql"
INPUTS = ("tripadvisor_place", "foody_places", "osm_place", "booking_place")
OUTPUTS = ("place_match_candidate", "place", "place_source_mapping")
GEOGRAPHY = "travel.gold_v2.osm_place_destination"


def read_rows(spark, table, required=False):
    if not spark.catalog.tableExists(table):
        if required:
            raise ValueError(
                f"Missing input {table}; materialize its upstream asset first"
            )
        return []
    spark.catalog.refreshTable(table)
    return [r.asDict(recursive=True) for r in spark.table(table).collect()]


def snapshot(spark, table):
    row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()
    return int(row.snapshot_id) if row else None


def read_inputs(spark, rules):
    from pyspark.sql import functions as F

    inputs = {}
    snapshots = {}
    for table in INPUTS:
        target = f"travel.silver_v2.{table}"
        print(f"Reading {target}", flush=True)
        if not spark.catalog.tableExists(target):
            raise ValueError(
                f"Missing input {target}; materialize its upstream asset first"
            )
        snapshots[target] = snapshot(spark, target)
        frame = spark.read.option("snapshot-id", snapshots[target]).table(target)
        if table == "osm_place":
            frame = frame.select(
                "osm_type",
                "osm_id",
                "name",
                "name_vi",
                "name_en",
                "category",
                "subcategory",
                "latitude",
                "longitude",
                "address",
                "geometry",
                *[
                    F.element_at("tags", F.lit(tag)).alias(tag)
                    for tag in ("alt_name", "official_name", "short_name")
                ],
            )
        inputs[table] = [r.asDict() for r in frame.collect()]
        print(f"Read {target}: {len(inputs[table])} rows", flush=True)
    if not spark.catalog.tableExists(GEOGRAPHY):
        raise ValueError(f"Missing input {GEOGRAPHY}; run geographic assignment first")
    snapshots[GEOGRAPHY] = snapshot(spark, GEOGRAPHY)
    geography = (
        spark.read.option("snapshot-id", snapshots[GEOGRAPHY])
        .table(GEOGRAPHY)
        .where("assignment_status = 'assigned' AND province_id IS NOT NULL")
        .groupBy("osm_type", "osm_id")
        .agg(F.collect_set("province_id").alias("provinces"))
    )
    geography_rows = geography.collect()
    print(f"Read assigned geography: {len(geography_rows)} OSM identities", flush=True)
    provinces = {
        (r.osm_type, r.osm_id): r.provinces[0]
        for r in geography_rows
        if len(r.provinces) == 1
    }
    records = build_records(
        inputs, provinces, load_yaml(ROOT / rules["tripadvisor_domain_mapping"])
    )
    return records, snapshots, {table: len(rows) for table, rows in inputs.items()}


def candidate_signature(rows):
    return {tuple(sorted(row.items())) for row in rows}


def removed_unnamed_osm(spark, records, previous_mapping, source_snapshot):
    """Validate missing keys against committed cleanup snapshots and their parents."""
    current = {r.identity for r in records}
    missing = {
        (r["source"], r["source_key"])
        for r in previous_mapping
        if r["source"] == "osm" and (r["source"], r["source_key"]) not in current
    }
    if not missing:
        return set()
    target = "travel.silver_v2.osm_place"
    history = {
        int(r.snapshot_id): r
        for r in spark.table(target + ".snapshots")
        .select("snapshot_id", "parent_id", "summary")
        .collect()
    }
    certified = set()
    key = source_snapshot
    visited = set()
    while key is not None and key in history and missing - certified:
        if key in visited:
            raise ValueError("OSM snapshot ancestry cycle")
        visited.add(key)
        row = history[key]
        if (
            row.summary.get("osm.name-policy") == "coalesce-name-vi-en-v1"
            and int(row.summary.get("osm.rows-deleted", "0")) > 0
        ):
            if row.parent_id is None:
                raise ValueError("OSM cleanup has no verifiable parent snapshot")
            old = (
                spark.read.option("snapshot-id", row.parent_id)
                .table(target)
                .where("name IS NULL AND name_vi IS NULL AND name_en IS NULL")
                .select("osm_type", "osm_id")
            )
            kept = spark.read.option("snapshot-id", row.snapshot_id).table(target)
            old = old.join(
                kept.select("osm_type", "osm_id"), ["osm_type", "osm_id"], "left_anti"
            ).collect()
            certified.update(("osm", f"{r.osm_type}:{r.osm_id}") for r in old)
        key = int(row.parent_id) if row.parent_id is not None else None
    if missing - certified:
        raise ValueError("Missing OSM sources are not certified unnamed removals")
    return missing


def run(spark, args):
    started = time.monotonic()
    rules = load_yaml(args.rules)
    if not 0 < rules["name_threshold"] <= 100 or rules["coordinate_tolerance_m"] <= 0:
        raise ValueError("Invalid name threshold or coordinate tolerance")
    with table_write_lock(spark, "travel.silver_v2.place_resolution"):
        records, snapshots, counts = read_inputs(spark, rules)
        previous = {
            table: read_rows(spark, f"travel.silver_v2.{table}") for table in OUTPUTS
        }
        removed = removed_unnamed_osm(
            spark,
            records,
            previous["place_source_mapping"],
            snapshots["travel.silver_v2.osm_place"],
        )
        previous, removals = prune_removed_osm(previous, removed)
        print(f"Verified OSM name-policy cleanup: {removals}", flush=True)
        if args.stage == "resolve" and not spark.catalog.tableExists(
            "travel.silver_v2.place_match_candidate"
        ):
            raise ValueError(
                "Materialize place_match_candidate before resolving places"
            )
        decisions = manual_decisions(previous["place_match_candidate"], args.decisions)
        print(
            f"Matching {len(records)} sources; manual decisions={len(decisions)}",
            flush=True,
        )
        candidates = generate_candidates(
            records, rules, decisions, progress=lambda msg: print(msg, flush=True)
        )
        print(f"Evaluating {len(candidates)} candidate pairs", flush=True)
        groups, candidates = evaluate(records, candidates, rules)
        print(f"Matching finished: {len(candidates)} candidate pairs", flush=True)
        if args.stage == "resolve" and candidate_signature(
            candidates
        ) != candidate_signature(previous["place_match_candidate"]):
            raise ValueError(
                "Inputs or rules changed; materialize place_match_candidate first"
            )
        tables = {}
        if args.stage in ("candidates", "all"):
            tables["place_match_candidate"] = candidates
        if args.stage in ("resolve", "all"):
            places, mappings = resolve(
                groups,
                candidates,
                previous["place"],
                previous["place_source_mapping"],
                rules,
            )
            tables.update(place=places, place_source_mapping=mappings)
        # Check all input snapshots again immediately before committing any output.
        if any(snapshot(spark, table) != value for table, value in snapshots.items()):
            raise ValueError(
                "Inputs changed during matching; retry against a consistent snapshot"
            )
        writes = {}
        for table, rows in tables.items():
            writes[table] = write_table(
                spark, table, rows, args.execute_writes, ddl_path=DDL, partitions=4
            )
        if args.execute_writes and "place_source_mapping" in tables:
            orphan = spark.sql("""
                SELECT m.source_key FROM travel.silver_v2.place_source_mapping m
                LEFT JOIN travel.silver_v2.place p ON m.place_id=p.place_id
                WHERE p.place_id IS NULL OR p.merged_into_place_id IS NOT NULL LIMIT 1
            """).count()
            if orphan:
                raise ValueError(
                    "Mapping references an absent or redirected canonical place"
                )
        report = {
            "stage": args.stage,
            "input_rows": counts,
            "input_snapshots": snapshots,
            "row_counts": {table: len(rows) for table, rows in tables.items()},
            "writes": writes,
            "candidate_status": dict(Counter(r["status"] for r in candidates)),
            "source_cleanup": removals,
            "candidate_reasons": dict(Counter(r["reason"] for r in candidates)),
            "active_places": len(groups.members),
            "elapsed_seconds": round(time.monotonic() - started, 2),
            "writes_authorized": args.execute_writes,
        }
        if writes and all(
            w["status"] in ("skipped", "unchanged") for w in writes.values()
        ):
            print("Thành công, không có dữ liệu mới được cập nhật", flush=True)
        print(json.dumps(report, ensure_ascii=False, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--stage", choices=("candidates", "resolve", "all"), default="all"
    )
    parser.add_argument(
        "--rules", type=Path, default=ROOT / "configs/matching/place_resolution.yaml"
    )
    parser.add_argument("--decisions", type=Path)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    os.environ.update(
        SPARK_DRIVER_PORT="0",
        SPARK_BLOCK_MANAGER_PORT="0",
        SPARK_APPLICATION_CORES="1",
        SPARK_EXECUTOR_CORES="1",
        SPARK_EXECUTOR_MEMORY="1g",
    )
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    try:
        run(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
