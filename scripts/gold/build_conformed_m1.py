"""Plan/write the isolated conformed Weather/Trends candidate; never switch APIs."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import tempfile
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from travel_intelligence.gold.conformed_contracts import (
    CALENDARS,
    CONTRACT_VERSION,
    KEYS,
    NAMESPACE,
    REFERENCES,
    TABLES,
)
from travel_intelligence.gold.conformed_m1 import (
    VOLATILE,
    build_candidate,
    fingerprint,
    load_policy,
)

SOURCES = {
    "weather": "travel.silver_v2.weather_daily",
    "trends": "travel.silver_v2.google_trends_monthly",
}
PINNED_FILES = (
    "scripts/gold/build_conformed_m1.py",
    "scripts/smoke/spark_iceberg_smoke.py",
    "src/travel_intelligence/common/spark.py",
    "src/travel_intelligence/common/configuration.py",
    "src/travel_intelligence/gold/conformed_contracts.py",
    "src/travel_intelligence/gold/conformed_m1.py",
    "src/travel_intelligence/gold/contracts.py",
    "src/travel_intelligence/gold/weather_monthly.py",
    "src/travel_intelligence/silver/province.py",
    "src/travel_intelligence/silver/weather.py",
    "src/travel_intelligence/ingestion/tripadvisor.py",
    "src/travel_intelligence/ingestion/open_meteo_capture.py",
    "src/travel_intelligence/ingestion/open_meteo_request.py",
)


def snapshot_id(value: str) -> str:
    if not value.isascii() or not value.isdigit() or not 0 < int(value) <= 2**63 - 1:
        raise argparse.ArgumentTypeError("Expected positive signed 64-bit snapshot ID")
    return str(int(value))


def build_id(value: str) -> str:
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", value):
        raise argparse.ArgumentTypeError("Expected sha256:<64 lowercase hex digits>")
    return value


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for source in SOURCES:
        parser.add_argument(f"--{source}-snapshot-id", type=snapshot_id, required=True)
        parser.add_argument(f"--{source}-build-id", type=build_id, required=True)
    parser.add_argument("--expected-release-id", type=build_id)
    parser.add_argument("--execute-writes", action="store_true")
    return parser.parse_args(argv)


def input_contract(root: Path, args) -> tuple[dict, dict, object]:
    config, taxonomy, config_hashes = load_policy(root)
    hashes = {
        path: hashlib.sha256((root / path).read_bytes()).hexdigest()
        for path in PINNED_FILES
    }
    inputs = {
        "contract_version": CONTRACT_VERSION,
        "namespace": NAMESPACE,
        "silver_inputs": {
            name: {
                "table": table,
                "snapshot_id": getattr(args, f"{name}_snapshot_id"),
                "build_id": getattr(args, f"{name}_build_id"),
            }
            for name, table in SOURCES.items()
        },
        "code_sha256": hashes,
        "configuration_sha256": config_hashes,
        "schemas": {t.name: t.columns_sql for t in TABLES},
        "timezone": config["reporting_timezone"],
        "weather_geography_basis": config["weather_mapping_basis"],
        "product_cutover": False,
    }
    return inputs, config, taxonomy


@contextmanager
def writer_lock(directory: Path, enabled: bool):
    """One writer in this Spark service; never steal/remove another lock."""
    if not enabled:
        yield
        return
    path = directory / "travel-gold-conformed-m1.writer.lock"
    with path.open("x", encoding="utf-8") as handle:
        handle.write(
            json.dumps(
                {
                    "attempt": uuid.uuid4().hex,
                    "started_at": datetime.now(timezone.utc).isoformat(),
                }
            )
        )
        handle.flush()
        try:
            yield
        finally:
            # Delete only this process's task-owned lock, not any table or data.
            handle.close()
            path.unlink()


def schema_signature(schema):
    return [(f.name, f.dataType.simpleString(), f.nullable) for f in schema]


def same(left, right, columns) -> bool:
    a, b = left.select(*columns), right.select(*columns)
    return (
        a.count() == b.count()
        and not a.exceptAll(b).limit(1).count()
        and not b.exceptAll(a).limit(1).count()
    )


def write_candidate(spark, frames, expected_schemas, release_id: str) -> dict:
    from pyspark.sql import functions as F

    # Preflight every existing schema before the first mutation.
    for table in TABLES:
        target = table.qualified_name(NAMESPACE)
        if spark.catalog.tableExists(target) and (
            schema_signature(spark.table(target).schema)
            != schema_signature(expected_schemas[table.name])
        ):
            raise ValueError(f"Existing candidate schema differs: {target}")

    # Also reject conflicting data in any already-written table before appending.
    actions = {}
    for table in TABLES:
        name, target = table.name, table.qualified_name(NAMESPACE)
        frame = frames[name]
        if not spark.catalog.tableExists(target):
            actions[name] = (frame, "written")
            continue
        existing = spark.table(target)
        columns = [c for c in frame.columns if c not in VOLATILE]
        if name in CALENDARS:
            keys = list(KEYS[name])
            if (
                existing.groupBy(*keys)
                .count()
                .where(F.col("count") > 1)
                .limit(1)
                .count()
            ):
                raise ValueError(f"Duplicate global calendar keys: {target}")
            overlap = existing.join(frame.select(*keys), keys, "inner")
            candidate_overlap = frame.join(existing.select(*keys), keys, "inner")
            if not same(overlap, candidate_overlap, columns):
                raise ValueError(f"Calendar content conflicts: {target}")
            missing = frame.join(existing.select(*keys), keys, "left_anti")
            actions[name] = (
                missing,
                "extended" if missing.limit(1).count() else "already_present",
            )
        else:
            existing = existing.where(F.col("release_id") == release_id)
            if existing.limit(1).count():
                if not same(existing, frame, columns):
                    raise ValueError(f"Existing release differs: {target}")
                actions[name] = (frame.limit(0), "already_present")
            else:
                actions[name] = (frame, "written")

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS travel.{NAMESPACE}")
    output = {}
    for table in TABLES:
        name, target = table.name, table.qualified_name(NAMESPACE)
        spark.sql(table.create_sql(NAMESPACE))
        frame, status = actions[name]
        if status != "already_present":
            frame.select(*frames[name].columns).writeTo(target).append()
        spark.catalog.refreshTable(target)
        refs = spark.sql(
            f"SELECT snapshot_id FROM {target}.refs WHERE name = 'main'"
        ).collect()
        if len(refs) != 1:
            raise ValueError(f"Missing committed snapshot: {target}")
        snapshot = str(refs[0]["snapshot_id"])
        actual = spark.read.option("snapshot-id", snapshot).table(target)
        if name in CALENDARS:
            actual = actual.join(
                frames[name].select(*KEYS[name]), list(KEYS[name]), "inner"
            )
        else:
            actual = actual.where(F.col("release_id") == release_id)
        if not same(
            actual, frames[name], [c for c in frames[name].columns if c not in VOLATILE]
        ):
            raise ValueError(f"Read-after-write candidate mismatch: {target}")
        output[name] = {
            "table": target,
            "snapshot_id": snapshot,
            "status": status,
            "row_count": frames[name].count(),
            "spark_snapshot_verified": True,
        }
    return output


def verification_sql(snapshots: dict, release_id: str) -> str:
    statements = []
    for table in TABLES:
        name = table.name
        pin = snapshots[name]
        keys = ", ".join(KEYS[name])
        distinct = (
            f"count(DISTINCT {keys})"
            if len(KEYS[name]) == 1
            else f"count(DISTINCT ROW({keys}))"
        )
        where = "" if name in CALENDARS else f" WHERE release_id = '{release_id}'"
        statements.append(
            f"SELECT '{name}' AS table_name, count(*) AS records, "
            f"{distinct} AS unique_keys "
            f"FROM {pin['table']} FOR VERSION AS OF {pin['snapshot_id']}{where}"
        )
    return "\nUNION ALL\n".join(statements) + ";"


def foreign_key_sql(snapshots: dict, release_id: str) -> str:
    def relation(name):
        pin = snapshots[name]
        where = "" if name in CALENDARS else f" WHERE release_id = '{release_id}'"
        return (
            f"(SELECT * FROM {pin['table']} "
            f"FOR VERSION AS OF {pin['snapshot_id']}{where})"
        )

    statements = []
    for child, local, parent, remote in REFERENCES:
        scope = "" if parent in CALENDARS else " AND c.release_id = p.release_id"
        statements.append(
            f"SELECT '{child}.{local}' AS reference_name, "
            f"count_if(c.{local} IS NOT NULL AND p.{remote} IS NULL) AS orphan_keys "
            f"FROM {relation(child)} c LEFT JOIN {relation(parent)} p "
            f"ON c.{local} = p.{remote}{scope}"
        )
    return "\nUNION ALL\n".join(statements) + ";"


def main(argv=None):
    args = parse_args(argv)
    root = Path(__file__).resolve().parents[2]
    inputs, config, taxonomy = input_contract(root, args)
    release_id = fingerprint(inputs)
    if args.execute_writes and args.expected_release_id != release_id:
        raise ValueError("WRITE requires --expected-release-id from the current PLAN")

    # PySpark's naive datetime conversion also uses the Python process timezone.
    # This CLI is supported in the existing Linux Spark service, not Windows.
    if not hasattr(time, "tzset"):
        raise RuntimeError("Run this CLI inside the Linux Docker Compose Spark service")
    os.environ["TZ"] = "UTC"
    time.tzset()

    # Spark, environment credentials and catalog access are deliberately after guard.
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType

    from scripts.smoke.spark_iceberg_smoke import build_spark

    with writer_lock(Path(tempfile.gettempdir()), args.execute_writes):
        spark = build_spark()
        frames = {}
        try:
            spark.conf.set("spark.sql.session.timeZone", "UTC")
            sources = {
                name: spark.read.option("snapshot-id", pin["snapshot_id"])
                .table(pin["table"])
                .where(F.col("silver_build_id") == pin["build_id"])
                for name, pin in inputs["silver_inputs"].items()
            }
            rows, report = build_candidate(
                (
                    r.asDict(recursive=True)
                    for r in sources["weather"].toLocalIterator()
                ),
                (r.asDict(recursive=True) for r in sources["trends"].toLocalIterator()),
                config=config,
                taxonomy=taxonomy,
                build_inputs=inputs,
                gold_run_id="gold_run:" + uuid.uuid4().hex,
                built_at=datetime.now(timezone.utc),
            )
            expected = {}
            for table in TABLES:
                parsed = (
                    spark._jsparkSession.sessionState()
                    .sqlParser()
                    .parseTableSchema(table.columns_sql)
                )
                schema = StructType.fromJson(json.loads(parsed.json()))
                expected[table.name] = schema
                if any(set(r) != set(schema.fieldNames()) for r in rows[table.name]):
                    raise ValueError(
                        f"Mapped fields differ from contract: {table.name}"
                    )
                frame = spark.createDataFrame(rows[table.name], schema).cache()
                frames[table.name] = frame
                if frame.count() != len(rows[table.name]):
                    raise ValueError(f"Spark row count mismatch: {table.name}")
                target = table.qualified_name(NAMESPACE)
                if spark.catalog.tableExists(target) and (
                    schema_signature(spark.table(target).schema)
                    != schema_signature(schema)
                ):
                    raise ValueError(f"Existing candidate schema differs: {target}")
            current, _, _ = input_contract(root, args)
            if current != inputs:
                raise ValueError(
                    "Code/config/schema changed during PLAN; retry after review"
                )
            snapshots = (
                write_candidate(spark, frames, expected, release_id)
                if args.execute_writes
                else {}
            )
            report.update(
                {
                    "mode": "WRITE" if args.execute_writes else "PLAN",
                    "namespace": f"travel.{NAMESPACE}",
                    "build_inputs": inputs,
                    "spark_schema_verified": True,
                    "logical_keys_verified": True,
                    "table_snapshots": snapshots,
                    "trino_verified": False,
                    "api_cutover_performed": False,
                    "qdrant_modified": False,
                }
            )
            if snapshots:
                report["trino_count_verification_sql"] = verification_sql(
                    snapshots, release_id
                )
                report["trino_fk_verification_sql"] = foreign_key_sql(
                    snapshots, release_id
                )
            print(json.dumps(report, ensure_ascii=True, indent=2, allow_nan=False))
        finally:
            for frame in frames.values():
                frame.unpersist()
            spark.stop()


if __name__ == "__main__":
    main()
