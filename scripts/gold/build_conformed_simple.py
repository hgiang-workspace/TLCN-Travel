"""Build V5 with inline review aspects from acknowledged V4 pins."""

import argparse
import hashlib
import json
import os
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from scripts.gold.build_conformed_events import read_report
from scripts.gold.build_conformed_m1 import build_id, schema_signature, writer_lock
from scripts.gold.build_conformed_slim import COUNTS as V4_COUNTS
from scripts.gold.conformed_candidate_store import verification_sql
from scripts.gold.conformed_versioned_store import write_versioned_frames
from scripts.gold.publish_business_analytics import read_csv, read_json
from travel_intelligence.gold.conformed_m1 import fingerprint
from travel_intelligence.gold.conformed_simple import project_simple
from travel_intelligence.gold.conformed_simple_contracts import (
    ASPECT_FIELDS,
    ASPECT_IDENTITY,
    CALENDARS,
    KEYS,
    NAMESPACE,
    OMITTED,
    REFERENCES,
    RENAMED,
    TABLES,
    VERSION,
)
from travel_intelligence.gold.conformed_simple_queries import verification_queries

COUNTS = {
    RENAMED.get(name, name): count
    for name, count in V4_COUNTS.items()
    if name not in OMITTED
}
CODE = (
    "scripts/gold/build_conformed_simple.py",
    "scripts/gold/conformed_versioned_store.py",
    "src/travel_intelligence/gold/conformed_simple.py",
    "src/travel_intelligence/gold/conformed_simple_contracts.py",
    "src/travel_intelligence/gold/conformed_simple_queries.py",
)


def prepare(root, parent_report):
    from scripts.gold.build_conformed_slim import prepare as prepare_v4
    from scripts.gold.verify_slim_evidence import verify as verify_v4

    v4_inputs, _ = prepare_v4(root, "artifacts/gold-b2b-v3-write.json")
    parent, parent_hash = read_report(root, parent_report)
    verify_v4(
        parent,
        read_json(root / "artifacts/gold-b2b-v4-rerun.json"),
        read_csv(
            root / "artifacts/gold-b2b-v4-counts.csv",
            ["table_name", "records", "unique_keys"],
        ),
        read_csv(
            root / "artifacts/gold-b2b-v4-fk.csv", ["reference_name", "orphan_keys"]
        ),
        read_csv(
            root / "artifacts/gold-b2b-v4-native.csv", ["reference_name", "orphan_keys"]
        ),
        read_csv(root / "artifacts/gold-b2b-v4-queries.csv", ["query_name", "records"]),
        v4_inputs,
    )
    policy = {
        "omitted_dimensions": sorted(OMITTED),
        "renamed_tables": RENAMED,
        "aspect_fields": list(ASPECT_FIELDS),
        "aspect_identity": list(ASPECT_IDENTITY),
        "operator_keys_and_attributes_unchanged": True,
        "retained_measures_and_nulls_unchanged": True,
        "serving_cutover": False,
        "old_data_modified": False,
    }
    return {
        "contract_version": VERSION,
        "namespace": NAMESPACE,
        "parent_release_id": parent["release_id"],
        "parent_report_sha256": parent_hash,
        "parent_table_pins": parent["table_snapshots"],
        "origin_silver_inputs": parent["build_inputs"]["origin_silver_inputs"],
        "schemas": {t.name: t.columns_sql for t in TABLES},
        "policy": policy,
        "code_sha256": {
            p: hashlib.sha256((root / p).read_bytes()).hexdigest() for p in CODE
        },
    }, parent


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parent-report", default="artifacts/gold-b2b-v4-write.json")
    parser.add_argument("--expected-release-id", type=build_id)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args(argv)
    root = Path(__file__).resolve().parents[2]
    inputs, parent = prepare(root, args.parent_report)
    release = fingerprint(inputs)
    if args.execute_writes and args.expected_release_id != release:
        raise ValueError("WRITE requires expected release ID from current V5 PLAN")
    if not hasattr(time, "tzset"):
        raise RuntimeError("Run inside the Linux Spark service")
    os.environ["TZ"] = "UTC"
    time.tzset()
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType

    from scripts.smoke.spark_iceberg_smoke import build_spark

    frames = {}
    with writer_lock(Path(tempfile.gettempdir()), args.execute_writes):
        spark = build_spark()
        try:
            spark.conf.set("spark.sql.session.timeZone", "UTC")
            original = {}
            for name, pin in inputs["parent_table_pins"].items():
                frame = spark.read.option("snapshot-id", pin["snapshot_id"]).table(
                    pin["table"]
                )
                if name not in CALENDARS:
                    frame = frame.where(
                        F.col("release_id") == inputs["parent_release_id"]
                    )
                parsed = (
                    spark._jsparkSession.sessionState()
                    .sqlParser()
                    .parseTableSchema(parent["build_inputs"]["schemas"][name])
                )
                expected_parent = StructType.fromJson(json.loads(parsed.json()))
                if schema_signature(frame.schema) != schema_signature(expected_parent):
                    raise ValueError("Pinned V4 schema differs: " + name)
                rows = [row.asDict(recursive=True) for row in frame.toLocalIterator()]
                if len(rows) != pin["row_count"]:
                    raise ValueError("Pinned V4 count differs: " + name)
                original[name] = rows
            rows, report = project_simple(
                original,
                parent_release=inputs["parent_release_id"],
                release=release,
                run_id="gold_run:" + uuid.uuid4().hex,
                built_at=datetime.now(timezone.utc).replace(tzinfo=None),
                config_fingerprint=fingerprint(inputs["policy"]),
            )
            if report["table_counts"] != COUNTS:
                raise ValueError("V5 baseline row counts differ")
            schemas = {}
            for table in TABLES:
                parsed = (
                    spark._jsparkSession.sessionState()
                    .sqlParser()
                    .parseTableSchema(table.columns_sql)
                )
                schema = StructType.fromJson(json.loads(parsed.json()))
                schemas[table.name] = schema
                frame = spark.createDataFrame(rows[table.name], schema).cache()
                frames[table.name] = frame
                if frame.count() != len(rows[table.name]):
                    raise ValueError("V5 Spark row count differs: " + table.name)
                target = table.qualified_name(NAMESPACE)
                if spark.catalog.tableExists(target) and schema_signature(
                    spark.table(target).schema
                ) != schema_signature(schema):
                    raise ValueError("Existing V5 schema differs: " + target)
            if prepare(root, args.parent_report)[0] != inputs:
                raise ValueError("V5 inputs/code changed during build")
            pins = (
                write_versioned_frames(
                    spark,
                    frames,
                    schemas,
                    release,
                    TABLES,
                    KEYS,
                    namespace=NAMESPACE,
                    calendars=CALENDARS,
                )
                if args.execute_writes
                else {}
            )
            report.update(
                mode="WRITE" if args.execute_writes else "PLAN",
                namespace="travel." + NAMESPACE,
                build_inputs=inputs,
                spark_schema_verified=True,
                logical_keys_verified=True,
                parent_gold_verified=True,
                table_snapshots=pins,
                trino_verified=False,
                api_cutover_performed=False,
                parent_data_modified=False,
            )
            if pins:
                counts, fks = verification_sql(pins, release, TABLES, KEYS, REFERENCES)
                queries, query_checks, native_checks = verification_queries(
                    pins, release
                )
                report.update(
                    trino_count_verification_sql=counts,
                    trino_fk_verification_sql=fks,
                    analytical_queries=queries,
                    trino_query_verification_sql=query_checks,
                    trino_native_reference_sql=native_checks,
                )
            print(json.dumps(report, ensure_ascii=True, indent=2, allow_nan=False))
        finally:
            for frame in frames.values():
                frame.unpersist()
            spark.stop()


if __name__ == "__main__":
    main()
