#!/usr/bin/env python3
"""Native Bronze normalization. Default is read-only; explicit flag enables writes."""

import argparse
import json
import os
import sys
from dataclasses import asdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from minio import Minio

from scripts.setup.iceberg_tables import definitions
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.ingestion.bronze_read import (
    BronzeObjectPin,
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.silver.candidate_writer import (
    PartialCommitError,
    SparkIcebergCandidateAdapter,
    WriteAuthorization,
    commit_candidate,
    plan_candidate,
    validate_candidate,
    verify_candidate,
    _attach_spark_utc,
    _native_equal,
    _native_place_transition,
    normalize_rows_for_spark,
)
from travel_intelligence.silver.tripadvisor_v2 import (
    SILVER_TABLES,
    KEYS,
    table_payload_hash,
    build_native_candidate_manifest,
)
from travel_intelligence.silver.tripadvisor_v2_read import (
    TripAdvisorSilverV2BuildAssembler,
)


def assemble(manifest_keys, expected_pins=None):
    client = Minio(
        os.getenv("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
    )
    store = MinioObjectStore(
        client,
        os.getenv("MINIO_BUCKET", os.getenv("BRONZE_BUCKET", "travel-lakehouse")),
    )
    if not manifest_keys or len(set(manifest_keys)) != len(manifest_keys):
        raise ValueError("Distinct explicit Bronze manifest keys are required")
    pins = tuple(
        sorted(
            expected_pins or pin_bronze_objects(store, manifest_keys),
            key=lambda pin: pin.manifest_key,
        )
    )
    if [pin.manifest_key for pin in pins] != sorted(manifest_keys):
        raise ValueError("Expected pins do not match requested manifests")
    reader = BronzeSnapshotReader(store, allowed_sources=("tripadvisor",))
    rows, build_id = TripAdvisorSilverV2BuildAssembler(reader).assemble_bronze_only(
        pins
    )
    manifest = build_native_candidate_manifest(rows, bronze_pins=pins)
    if manifest.build_id != build_id:
        raise ValueError("Native assembly/manifest identity mismatch")
    return reader, pins, validate_candidate(plan_candidate(rows, manifest))


def verify_trino(database, adapter, build):
    """Verify exact-snapshot source coverage, including rows owned by older builds."""
    result = {}
    for table in SILVER_TABLES:
        expected = list(
            normalize_rows_for_spark(
                table, build.rows.tables[table], adapter.candidate_schema(table)
            )
        )
        snapshot = build.snapshot_ids[table]
        if snapshot is None:
            if expected or adapter.current_snapshot(table) is not None:
                raise RuntimeError(f"Unpinned native verification: {table}")
            result[table] = {"covered_input_rows": 0, "matched_stored_rows": 0}
            continue
        keys = ("source_id", "place_id") if table == "source_place" else KEYS[table]
        identities = sorted({tuple(row[k] for k in keys) for row in expected})
        stored = []
        for start in range(0, len(identities), 250):
            chunk = identities[start : start + 250]
            predicate = " OR ".join(
                "(" + " AND ".join(f"{key} = ?" for key in keys) + ")" for _ in chunk
            )
            stored.extend(
                database.fetch_all(
                    f"SELECT * FROM travel.silver_v2.{table} FOR VERSION AS OF ? WHERE {predicate}",
                    (
                        int(snapshot),
                        *(value for identity in chunk for value in identity),
                    ),
                )
            )
        stored = [_attach_spark_utc(row) for row in stored]
        identities = [tuple(row[k] for k in KEYS[table]) for row in stored]
        if len(identities) != len(set(identities)):
            raise RuntimeError(f"Trino duplicate keys: {table}")
        if table == "source_place":
            if any(_native_place_transition(expected, stored)):
                raise RuntimeError("Trino source_place SCD2 coverage mismatch")
        else:
            indexed = dict(zip(identities, stored))
            for row in expected:
                match = indexed.get(tuple(row[k] for k in KEYS[table]))
                if match is None or not _native_equal(table, row, match):
                    raise RuntimeError(f"Trino source coverage mismatch: {table}")
        result[table] = {
            "covered_input_rows": len(expected),
            "matched_stored_rows": len(stored),
            "matched_stored_payload_hash": table_payload_hash(stored, KEYS[table]),
        }
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-key", action="append", required=True)
    parser.add_argument("--expected-pins", type=Path)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    spark = None
    build = None
    commit_started = False
    adapter = None
    report = {
        "state": "PRE_WRITE_FAILED",
        "snapshot_ids": {},
        "plan": {},
        "counts": {},
        "writes_authorized": args.execute_writes,
    }
    try:
        expected = (
            tuple(
                BronzeObjectPin(**pin)
                for pin in json.loads(args.expected_pins.read_text())
            )
            if args.expected_pins
            else None
        )
        reader, pins, build = assemble(args.manifest_key, expected)
        report.update(
            build_id=build.manifest.build_id,
            manifest_hash=build.manifest.manifest_hash,
            bronze_pins=[asdict(pin) for pin in pins],
            counts={t: len(build.rows.tables[t]) for t in SILVER_TABLES},
            payload_hashes={
                t: v["payload_hash"] for t, v in build.manifest.table_payloads.items()
            },
        )
        from scripts.smoke.spark_iceberg_smoke import build_spark

        spark = build_spark()
        missing = [
            t
            for t in SILVER_TABLES
            if not spark.catalog.tableExists(f"travel.silver_v2.{t}")
        ]
        if missing:
            if not args.execute_writes:
                raise ValueError(
                    f"Missing Silver tables; bootstrap required: {missing}"
                )
            # Existing repository DDL, no alternate schema or replacement writer.
            ddl = definitions()
            spark.sql("CREATE NAMESPACE IF NOT EXISTS travel.silver_v2")
            for table in missing:
                spark.sql(ddl[f"travel.silver_v2.{table}"][1])
        adapter = SparkIcebergCandidateAdapter(spark, allow_unenriched_reviews=True)
        report["plan"] = adapter.preflight_candidate(
            build.rows, build_id=build.manifest.build_id
        )
        review_field = spark.table("travel.silver_v2.review").schema[
            "enrichment_generation_id"
        ]
        report["schema_change"] = (
            None
            if review_field.nullable or not report["plan"]["review"]["insert_rows"]
            else "review.enrichment_generation_id DROP NOT NULL"
        )
        reader.verify(pins)
        if not args.execute_writes:
            report["state"] = "PLAN"
        else:
            if report["schema_change"]:
                spark.sql(
                    "ALTER TABLE travel.silver_v2.review ALTER COLUMN enrichment_generation_id DROP NOT NULL"
                )
                spark.catalog.refreshTable("travel.silver_v2.review")
            commit_started = True
            build = commit_candidate(
                build, adapter, authorization=WriteAuthorization(True)
            )
            report["snapshot_ids"] = dict(build.snapshot_ids)
            build = verify_candidate(build, adapter)
            database = TrinoDatabase(ApiSettings.from_env())
            report["verification"] = verify_trino(database, adapter, build)
            report["committed_snapshot_ids"] = dict(adapter.committed_snapshot_ids)
            report["snapshot_semantics"] = (
                "verified input coverage; existing ownership preserved"
            )
            report["state"] = "VERIFIED"
        print(json.dumps(report, sort_keys=True), flush=True)
        return 0
    except Exception as exc:
        if isinstance(exc, PartialCommitError):
            build = exc.build
        if build is not None:
            report["snapshot_ids"] = dict(build.snapshot_ids)
        if commit_started:
            report["committed_snapshot_ids"] = dict(adapter.committed_snapshot_ids)
            observed = {}
            report["observed_main_snapshot_ids"] = {}
            for table in SILVER_TABLES:
                try:
                    report["observed_main_snapshot_ids"][table] = (
                        adapter.current_snapshot(table)
                    )
                    snapshots = spark.sql(
                        f"SELECT snapshot_id, summary FROM travel.silver_v2.{table}.snapshots"
                    ).collect()
                    observed[table] = [
                        int(row.snapshot_id)
                        for row in snapshots
                        if row.summary.get("silver.build-id") == build.manifest.build_id
                    ]
                except Exception:
                    observed[table] = None
                    report["observed_main_snapshot_ids"].setdefault(table, None)
            report["observed_build_snapshot_ids"] = observed
            report["state"] = (
                "PARTIAL_UNVERIFIED"
                if report["snapshot_ids"] or any(observed.values())
                else "COMMIT_UNKNOWN"
            )
        report["error"] = f"{type(exc).__name__}: {exc}"
        print(json.dumps(report, sort_keys=True), flush=True)
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
