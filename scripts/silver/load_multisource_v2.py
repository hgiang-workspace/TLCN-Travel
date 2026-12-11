#!/usr/bin/env python3
"""Load the three approved full Bronze v2 batches into existing Silver v2.

The command defaults to a read-only preflight.  ``--execute-writes`` enables
only the six allowlisted targets and never overwrites existing rows.

Optional ``--expected-pins`` reads a JSON list of existing BronzeObjectPin fields
(manifest_key, manifest_sha256, parquet_key, parquet_sha256) supplied by preflight.
Without it, this invocation freezes its own pins. The same pins are rechecked
before mutations. No pin registry or automatic recovery is created.
Failure reports distinguish acknowledged commits, observed current snapshots and
unknown metadata reads; an unacknowledged write is never assumed uncommitted.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

from minio import Minio

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.ingestion.bronze_read import (
    BronzeConsistencyError,
    BronzeObjectPin,
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.silver.multisource_v2 import (
    MULTISOURCE_TABLES,
    TABLE_KEYS,
    create_spark_dataframes,
    table_payload_hash,
)
from travel_intelligence.silver.multisource_v2_read import (
    MultiSourceSilverV2Assembly,
    MultiSourceSilverV2BuildAssembler,
    MultiSourceSilverV2BuildInput,
)

SHARED_TABLES = ("source_record", "data_quality_issue")
# Vexere decisions own the vexere_offer target after the catalog migration.
LEGACY_LOAD_TABLES = tuple(table for table in MULTISOURCE_TABLES if table != "vexere_offer")
LOAD_ORDER = (*SHARED_TABLES, *LEGACY_LOAD_TABLES)
TARGET_NAMESPACE = "travel.silver_v2"
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
DDL_PATH = REPOSITORY_ROOT / "infra/spark/sql/silver_v2_multisource_mvp_proposal.sql"
EXPECTED_MANIFEST_COUNTS = {"foody": 2855, "tiktok": 186, "vexere": 389}
PROTECTED_SILVER_TABLES = (
    "vexere_offer",
    "source_place",
    "source_record_place",
    "place_rating_observation",
    "place_rating_aspect_observation",
    "place_price_observation",
    "review",
    "review_sentiment",
    "review_aspect_sentiment",
)
PROTECTED_GOLD_TABLES = (
    "dim_place",
    "fact_place_overview",
    "fact_place_aspect",
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest-key", action="append", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument(
        "--expected-pins",
        type=Path,
        help="JSON list of existing BronzeObjectPin fields from caller preflight",
    )
    return parser.parse_args()


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"required environment variable is missing: {name}")
    return value


def _snapshot_ids(spark, namespace: str, tables: Sequence[str]):
    observed = {
        row.tableName for row in spark.sql(f"SHOW TABLES IN {namespace}").collect()
    }
    result = {}
    for table in tables:
        if table not in observed:
            result[table] = None
            continue
        spark.catalog.refreshTable(f"{namespace}.{table}")
        references = spark.sql(
            f"SELECT snapshot_id FROM {namespace}.{table}.refs WHERE name = 'main'"
        ).collect()
        if len(references) > 1:
            raise RuntimeError(f"ambiguous current snapshot for {table}")
        result[table] = int(references[0].snapshot_id) if references else None
    return result


def _attach_utc(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
    if isinstance(value, dict):
        return {key: _attach_utc(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_attach_utc(item) for item in value]
    return value


def _row_hash(row: Mapping[str, Any], key: tuple[str, ...]) -> str:
    return table_payload_hash((_attach_utc(dict(row)),), key)


def _candidate_rows(assembly: MultiSourceSilverV2Assembly):
    return {
        "source_record": assembly.source_record_rows,
        "data_quality_issue": assembly.data_quality_issue_rows,
        **assembly.business_rows.tables,
    }


def _keys(table: str) -> tuple[str, ...]:
    return {
        "source_record": ("source_record_sk",),
        "data_quality_issue": ("quality_issue_sk",),
        **TABLE_KEYS,
    }[table]


def _validate_manifest_sources(store, pins) -> None:
    observed = {}
    for pin in pins:
        data = store.get(pin.manifest_key)
        if data is None:
            raise RuntimeError("pinned Bronze manifest disappeared")
        manifest = json.loads(data)
        source = manifest.get("source_id")
        if source in observed:
            raise RuntimeError(f"multiple full batch pins supplied for {source}")
        observed[source] = int(manifest.get("row_count", -1))
    if observed != EXPECTED_MANIFEST_COUNTS:
        raise RuntimeError(f"approved full Bronze v2 batch set mismatch: {observed!r}")


def _expected_schemas(spark, assembly):
    frames = create_spark_dataframes(spark, assembly.business_rows)
    frames["source_record"] = spark.createDataFrame(
        list(assembly.source_record_rows),
        spark.table(f"{TARGET_NAMESPACE}.source_record").schema,
    )
    frames["data_quality_issue"] = spark.createDataFrame(
        list(assembly.data_quality_issue_rows),
        spark.table(f"{TARGET_NAMESPACE}.data_quality_issue").schema,
    )
    return frames


def _schema_signature(schema):
    return tuple(
        (field.name, field.dataType.simpleString(), field.nullable)
        for field in schema.fields
    )


def _split_ddl(path: Path) -> tuple[str, ...]:
    content = path.read_text(encoding="utf-8")
    statements = []
    for part in content.split(";"):
        lines = [
            line for line in part.splitlines() if not line.lstrip().startswith("--")
        ]
        statement = "\n".join(lines).strip()
        if statement:
            statements.append(statement)
    if len(statements) != 4:
        raise RuntimeError("multi-source DDL must contain exactly four statements")
    return tuple(statements)


def _preflight_table_state(spark, assembly, frames):
    observed = {
        row.tableName
        for row in spark.sql(f"SHOW TABLES IN {TARGET_NAMESPACE}").collect()
    }
    rows_by_table = _candidate_rows(assembly)
    plan = {}
    for table in LOAD_ORDER:
        candidate = rows_by_table[table]
        if table not in observed:
            if table in SHARED_TABLES:
                raise RuntimeError(f"required shared table is missing: {table}")
            plan[table] = {"state": "CREATE_AND_APPEND", "missing": len(candidate)}
            continue
        actual_schema = spark.table(f"{TARGET_NAMESPACE}.{table}").schema
        if _schema_signature(actual_schema) != _schema_signature(frames[table].schema):
            raise RuntimeError(f"physical schema mismatch: {table}")
        key = _keys(table)
        current = [
            _attach_utc(row.asDict(recursive=True))
            for row in spark.table(f"{TARGET_NAMESPACE}.{table}").collect()
        ]
        current_by_key = {tuple(row[field] for field in key): row for row in current}
        if len(current_by_key) != len(current):
            raise RuntimeError(f"existing duplicate logical keys: {table}")
        candidate_by_key = {
            tuple(row[field] for field in key): dict(row) for row in candidate
        }
        if table in MULTISOURCE_TABLES and set(current_by_key) - set(candidate_by_key):
            raise RuntimeError(f"unexpected existing rows in {table}")
        missing = []
        for logical_key, row in candidate_by_key.items():
            existing = current_by_key.get(logical_key)
            if existing is None:
                missing.append(row)
            elif _row_hash(existing, key) != _row_hash(row, key):
                raise RuntimeError(f"conflicting existing payload in {table}")
        plan[table] = {
            "state": "SKIP_IDENTICAL" if not missing else "APPEND_MISSING",
            "missing": len(missing),
            "rows": tuple(missing),
        }
    return plan


def _append(spark, table: str, rows, schema) -> int:
    before = _snapshot_ids(spark, TARGET_NAMESPACE, (table,))[table]
    spark.createDataFrame(list(rows), schema).writeTo(
        f"{TARGET_NAMESPACE}.{table}"
    ).append()
    after = _snapshot_ids(spark, TARGET_NAMESPACE, (table,))[table]
    if after is None or after == before:
        raise RuntimeError(f"append did not create a snapshot for {table}")
    return after


def _verify_spark(spark, assembly, snapshots, tripadvisor_hash):
    result = {}
    for table in LOAD_ORDER:
        snapshot_id = snapshots[table]
        frame = (
            spark.read.option("snapshot-id", snapshot_id)
            .format("iceberg")
            .load(f"{TARGET_NAMESPACE}.{table}")
        )
        key = _keys(table)
        if table == "source_record":
            subset = frame.filter(frame.source_id.isin("foody", "tiktok", "vexere"))
        elif table == "data_quality_issue":
            subset = frame.filter(frame.silver_build_id == assembly.build_id)
        else:
            subset = frame
        materialized = [
            _attach_utc(row.asDict(recursive=True)) for row in subset.collect()
        ]
        actual_hash = table_payload_hash(materialized, key)
        if (
            len(materialized) != assembly.row_counts[table]
            or actual_hash != assembly.payload_hashes[table]
        ):
            raise RuntimeError(f"Spark committed payload mismatch: {table}")
        result[table] = {
            "snapshot_id": snapshot_id,
            "candidate_rows": len(materialized),
            "payload_hash": actual_hash,
            "total_rows": frame.count(),
        }
    source = (
        spark.read.option("snapshot-id", snapshots["source_record"])
        .format("iceberg")
        .load(f"{TARGET_NAMESPACE}.source_record")
    )
    if source.count() != 7433:
        raise RuntimeError("source_record total is not 7,433")
    tripadvisor = [
        _attach_utc(row.asDict(recursive=True))
        for row in source.filter(source.source_id == "tripadvisor").collect()
    ]
    if (
        len(tripadvisor) != 4003
        or table_payload_hash(tripadvisor, ("source_record_sk",)) != tripadvisor_hash
    ):
        raise RuntimeError("existing TripAdvisor source_record rows changed")
    comments = spark.table(f"{TARGET_NAMESPACE}.tiktok_comment")
    videos = spark.table(f"{TARGET_NAMESPACE}.tiktok_video")
    if comments.join(videos, "tiktok_video_sk", "left_anti").count():
        raise RuntimeError("TikTok parent-child verification failed")
    return result


def _verify_trino(snapshots):
    database = TrinoDatabase(ApiSettings.from_env())
    expected = {
        "source_record": 7433,
        "data_quality_issue": 2,
        "foody_place": 2855,
        "tiktok_video": 186,
        "tiktok_comment": 1178,
    }
    result = {}
    for table, count in expected.items():
        rows = database.fetch_all(
            f"SELECT count(*) AS rows FROM {TARGET_NAMESPACE}.{table} "
            "FOR VERSION AS OF ?",
            (snapshots[table],),
        )
        if len(rows) != 1 or int(rows[0]["rows"]) != count:
            raise RuntimeError(f"Trino snapshot count mismatch: {table}")
        result[table] = {"snapshot_id": snapshots[table], "rows": count}
    duplicate_checks = {
        "foody_place": "foody_place_sk",
        "tiktok_video": "tiktok_video_sk",
        "tiktok_comment": "tiktok_comment_sk",
    }
    for table, key in duplicate_checks.items():
        rows = database.fetch_all(
            f"SELECT count(*) - count(DISTINCT {key}) AS duplicates "
            f"FROM {TARGET_NAMESPACE}.{table} FOR VERSION AS OF ?",
            (snapshots[table],),
        )
        if int(rows[0]["duplicates"]):
            raise RuntimeError(f"Trino duplicate key verification failed: {table}")
    orphan = database.fetch_all(
        "SELECT count(*) AS rows FROM travel.silver_v2.tiktok_comment c "
        "LEFT JOIN travel.silver_v2.tiktok_video v "
        "ON c.tiktok_video_sk = v.tiktok_video_sk "
        "WHERE v.tiktok_video_sk IS NULL"
    )
    if int(orphan[0]["rows"]):
        raise RuntimeError("Trino TikTok parent-child verification failed")
    return result


def _input_pins(store, manifest_keys, expected_pins=None):
    keys = list(manifest_keys)
    if len(keys) != len(EXPECTED_MANIFEST_COUNTS) or len(set(keys)) != len(keys):
        raise BronzeConsistencyError("exactly three distinct manifest keys required")
    pins = (
        tuple(expected_pins)
        if expected_pins is not None
        else pin_bronze_objects(store, keys)
    )
    if (
        len(pins) != len(keys)
        or {p.manifest_key for p in pins} != set(keys)
        or len({p.parquet_key for p in pins}) != len(pins)
    ):
        raise BronzeConsistencyError("expected pins do not match exact manifest set")
    for pin in pins:
        if (
            not isinstance(pin.manifest_key, str)
            or not pin.manifest_key
            or not isinstance(pin.parquet_key, str)
            or not pin.parquet_key
            or any(
                not isinstance(value, str)
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", value)
                for value in (pin.manifest_sha256, pin.parquet_sha256)
            )
        ):
            raise BronzeConsistencyError("invalid Bronze content pin")
    return tuple(sorted(pins, key=lambda p: p.manifest_key))


def prepare(store, manifest_keys, *, expected_pins=None):
    pins = _input_pins(store, manifest_keys, expected_pins)
    _validate_manifest_sources(store, pins)
    reader = BronzeSnapshotReader(store, allowed_sources=("foody", "tiktok", "vexere"))
    return MultiSourceSilverV2BuildAssembler(reader).assemble(
        MultiSourceSilverV2BuildInput(pins)
    )


def main() -> None:
    args = parse_args()
    client = Minio(
        os.getenv("MINIO_ENDPOINT", "minio:9000"),
        access_key=_required("MINIO_ROOT_USER"),
        secret_key=_required("MINIO_ROOT_PASSWORD"),
        secure=False,
    )
    store = MinioObjectStore(client, os.getenv("MINIO_BUCKET", "travel-lakehouse"))
    expected_pins = None
    if getattr(args, "expected_pins", None) is not None:
        raw = json.loads(Path(args.expected_pins).read_text())
        if not isinstance(raw, list):
            raise BronzeConsistencyError("expected pins must be a JSON list")
        expected_pins = tuple(BronzeObjectPin(**item) for item in raw)
    pins = _input_pins(store, args.manifest_key, expected_pins)
    assembly = prepare(store, args.manifest_key, expected_pins=pins)
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        protected_before = {
            **_snapshot_ids(spark, "travel.silver_v2", PROTECTED_SILVER_TABLES),
            **{
                f"gold:{key}": value
                for key, value in _snapshot_ids(
                    spark, "travel.gold_v2", PROTECTED_GOLD_TABLES
                ).items()
            },
        }
        tripadvisor_rows = [
            _attach_utc(row.asDict(recursive=True))
            for row in spark.table(f"{TARGET_NAMESPACE}.source_record")
            .filter("source_id = 'tripadvisor'")
            .collect()
        ]
        if len(tripadvisor_rows) != 4003:
            raise RuntimeError("TripAdvisor source_record baseline changed")
        tripadvisor_hash = table_payload_hash(tripadvisor_rows, ("source_record_sk",))
        frames = _expected_schemas(spark, assembly)
        plan = _preflight_table_state(spark, assembly, frames)
        before = _snapshot_ids(spark, TARGET_NAMESPACE, LOAD_ORDER)
        report = {
            "build_id": assembly.build_id,
            "bronze_pins": [vars(pin) for pin in pins],
            "counts": dict(assembly.row_counts),
            "payload_hashes": dict(assembly.payload_hashes),
            "plan": {
                table: {key: value for key, value in item.items() if key != "rows"}
                for table, item in plan.items()
            },
            "writes_authorized": bool(args.execute_writes),
        }
        if not args.execute_writes:
            report.update(
                {
                    "state": "READ_ONLY_PREFLIGHT",
                    "snapshot_ids": before,
                    "protected_snapshots": protected_before,
                }
            )
            if all(item["state"] == "SKIP_IDENTICAL" for item in plan.values()):
                report["spark"] = _verify_spark(
                    spark, assembly, before, tripadvisor_hash
                )
                report["trino"] = _verify_trino(before)
                report["preflight_verification"] = "EXISTING_DATA_VERIFIED"
            else:
                report["preflight_verification"] = "CANDIDATE_ONLY_TARGET_INCOMPLETE"
            BronzeSnapshotReader(
                store, allowed_sources=EXPECTED_MANIFEST_COUNTS
            ).verify(pins)
            if _snapshot_ids(spark, TARGET_NAMESPACE, LOAD_ORDER) != before:
                raise RuntimeError(
                    "target snapshots changed during read-only preflight"
                )
            protected_after = {
                **_snapshot_ids(spark, "travel.silver_v2", PROTECTED_SILVER_TABLES),
                **{
                    f"gold:{key}": value
                    for key, value in _snapshot_ids(
                        spark, "travel.gold_v2", PROTECTED_GOLD_TABLES
                    ).items()
                },
            }
            if protected_after != protected_before:
                raise RuntimeError(
                    "protected snapshots changed during read-only preflight"
                )
            report["protected_snapshots_unchanged"] = True
            print(json.dumps(report, sort_keys=True))
            return
        created = []
        committed = {}
        attempted = set()
        reader = BronzeSnapshotReader(store, allowed_sources=EXPECTED_MANIFEST_COUNTS)
        try:
            # Recheck the SAME content pins after preflight and before mutations.
            reader.verify(pins)
            missing_tables = {
                table
                for table in LEGACY_LOAD_TABLES
                if plan[table]["state"] == "CREATE_AND_APPEND"
            }
            if missing_tables:
                for statement in _split_ddl(DDL_PATH):
                    table = statement.split("travel.silver_v2.", 1)[1].split()[0]
                    if table in missing_tables:
                        reader.verify(pins)
                        attempted.add(table)
                        spark.sql(statement)
                        created.append(table)
                if set(created) != missing_tables:
                    raise RuntimeError("not all required business tables were created")
                frames = _expected_schemas(spark, assembly)
                plan = _preflight_table_state(spark, assembly, frames)
            for table in LOAD_ORDER:
                rows = plan[table].get("rows", ())
                if not rows:
                    continue
                reader.verify(pins)
                attempted.add(table)
                committed[table] = _append(
                    spark,
                    table,
                    rows,
                    spark.table(f"{TARGET_NAMESPACE}.{table}").schema,
                )
            snapshots = _snapshot_ids(spark, TARGET_NAMESPACE, LOAD_ORDER)
            spark_verification = _verify_spark(
                spark, assembly, snapshots, tripadvisor_hash
            )
            trino_verification = _verify_trino(snapshots)
            protected_after = {
                **_snapshot_ids(spark, "travel.silver_v2", PROTECTED_SILVER_TABLES),
                **{
                    f"gold:{key}": value
                    for key, value in _snapshot_ids(
                        spark, "travel.gold_v2", PROTECTED_GOLD_TABLES
                    ).items()
                },
            }
            if protected_before != protected_after:
                raise RuntimeError("a protected TripAdvisor or Gold snapshot changed")
            report.update(
                {
                    "state": "COMMITTED_VERIFIED",
                    "created_tables": created,
                    "snapshot_ids": snapshots,
                    "spark": spark_verification,
                    "trino": trino_verification,
                    "protected_snapshots_unchanged": True,
                    "snapshot_changes": {
                        table: before[table] != snapshots[table] for table in LOAD_ORDER
                    },
                }
            )
            print(json.dumps(report, sort_keys=True))
        except BaseException as error:
            # Observe each table independently: one metadata failure must not
            # erase IDs already acknowledged or observable on other tables.
            observed = {}
            read_errors = {}
            for table in LOAD_ORDER:
                try:
                    observed[table] = _snapshot_ids(spark, TARGET_NAMESPACE, (table,))[
                        table
                    ]
                except Exception as read_error:
                    observed[table] = committed.get(table)
                    read_errors[table] = type(read_error).__name__
            changed = any(
                table not in read_errors and observed[table] != before[table]
                for table in LOAD_ORDER
            )
            state = (
                "PARTIAL"
                if committed or created or changed
                else "COMMIT_UNKNOWN"
                if attempted
                else "PRE_WRITE_FAILED"
            )
            report.update(
                {
                    "state": state,
                    "verification_state": "UNVERIFIED",
                    "failure_type": type(error).__name__,
                    "created_tables": created,
                    "attempted_tables": sorted(attempted),
                    "snapshot_ids": observed,
                    "committed_snapshot_ids": dict(committed),
                    "snapshot_read_errors": read_errors,
                }
            )
            print(json.dumps(report, sort_keys=True), file=sys.stderr)
            raise
    finally:
        failed = sys.exc_info()[0] is not None
        try:
            spark.stop()
        except Exception as cleanup_error:
            if not failed:
                raise
            print(
                f"Spark cleanup failed: {type(cleanup_error).__name__}", file=sys.stderr
            )


if __name__ == "__main__":
    main()
