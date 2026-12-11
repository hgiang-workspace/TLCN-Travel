"""Check or explicitly append the exact, previously verified weather Silver PLAN."""

import argparse
import hashlib
import json
import os
import re
from contextlib import contextmanager
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from minio import Minio

from travel_intelligence.ingestion.bronze_read import (
    BronzeObjectPin,
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.silver.weather import digest, map_record
from travel_intelligence.silver.weather_commit import TARGET, read_verified_plan

ROOT = Path(__file__).resolve().parents[2]
VIETNAM = ZoneInfo("Asia/Ho_Chi_Minh")


def signature(schema):
    return [
        (field.name, field.dataType.simpleString(), field.nullable) for field in schema
    ]


@contextmanager
def table_write_lock(spark, target):
    """Serialize the check and append across Dagster and direct Spark runs."""
    url = spark.conf.get("spark.sql.catalog.travel.uri")
    jvm = spark._jvm
    properties = jvm.java.util.Properties()
    properties.setProperty("user", os.environ["ICEBERG_DB_USER"])
    properties.setProperty("password", os.environ["ICEBERG_DB_PASSWORD"])
    connection = jvm.org.postgresql.Driver().connect(url, properties)
    try:
        connection.setAutoCommit(False)
        statement = connection.prepareStatement(
            "SELECT pg_advisory_xact_lock(hashtext(?))"
        )
        try:
            statement.setQueryTimeout(1800)
            statement.setString(1, target)
            statement.execute()
        finally:
            statement.close()
        yield
    finally:
        connection.close()


def write_verified(spark, frame, ddl, build_id, expected_count, *, target=TARGET):
    """Append one validated build or verify the one already committed."""
    columns = frame.columns

    with table_write_lock(spark, target):
        if spark.catalog.tableExists(target):
            spark.catalog.refreshTable(target)
            if signature(spark.table(target).schema) != signature(frame.schema):
                raise ValueError(f"Existing {target} schema differs; refusing write")
        else:
            spark.sql(ddl)
        existing = spark.table(target)
        existing = existing.where(existing.silver_build_id == build_id)
        status = "already_present"
        if not existing.limit(1).count():
            frame.writeTo(target).append()
            status = "written"

        spark.catalog.refreshTable(target)
        refs = spark.sql(
            f"SELECT snapshot_id FROM {target}.refs WHERE name = 'main'"
        ).collect()
        if len(refs) != 1 or refs[0]["snapshot_id"] is None:
            raise ValueError(f"Cannot resolve {target} snapshot; inspect before retry")
        snapshot = str(refs[0]["snapshot_id"])
        committed = spark.read.option("snapshot-id", snapshot).table(target)
        committed = committed.where(committed.silver_build_id == build_id).select(*columns)
        if (
            committed.count() != expected_count
            or committed.exceptAll(frame).limit(1).count()
            or frame.exceptAll(committed).limit(1).count()
        ):
            raise ValueError(f"{target} snapshot differs from the validated build")
    return {
        "status": status, "snapshot_id": snapshot, "spark_snapshot_verified": True,
    }


def bronze_manifest_keys(store, objects, source, record_types, as_of, selection):
    candidates = []
    for item in objects:
        if not item.object_name.endswith(".json"):
            continue
        raw = store.get(item.object_name)
        if raw is None:
            raise ValueError(f"Bronze manifest disappeared: {item.object_name}")
        manifest = json.loads(raw)
        if (
            manifest.get("status") == "success"
            and manifest.get("source_id") == source
            and manifest.get("record_type") in record_types
            and manifest.get("row_count", 0) > 0
        ):
            ingested = datetime.fromisoformat(manifest["ingested_at"])
            if ingested.tzinfo is None:
                raise ValueError("Bronze manifest ingestion time needs a timezone")
            if ingested <= as_of:
                candidates.append((item.object_name, ingested, manifest["row_count"]))
    if not candidates:
        raise ValueError(f"Missing Bronze input for {source} as of {as_of.isoformat()}")
    if selection == "all":
        return sorted(key for key, _, _ in candidates)
    if selection == "largest":
        return [max(candidates, key=lambda row: (row[2], row[1], row[0]))[0]]
    return [max(candidates, key=lambda row: (row[1], row[0]))[0]]


def load_silver(
    table, source, record_types, transform, *, version, source_files, select=None,
    selection="latest",
):
    from pyspark.sql.types import StructType

    from scripts.smoke.spark_iceberg_smoke import build_spark

    parser = argparse.ArgumentParser(description=f"Load the validated {table} Silver build")
    parser.add_argument("--manifest-key", action="append", default=[])
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
    args = parser.parse_args()
    as_of = args.as_of or datetime.now(VIETNAM)
    if as_of.tzinfo is None:
        parser.error("--as-of must include a UTC offset")
    as_of = as_of.astimezone(VIETNAM)

    client = Minio(
        os.environ.get("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    bucket = os.environ.get("BRONZE_BUCKET") or os.environ.get("S3_BUCKET", "travel-lakehouse")
    store = MinioObjectStore(client, bucket)
    prefix = f"bronze/_manifests/{source}/"
    keys = args.manifest_key or bronze_manifest_keys(
        store, client.list_objects(bucket, prefix=prefix, recursive=True),
        source, record_types, as_of, selection,
    )
    if (
        len(set(keys)) != len(keys)
        or any(not k.startswith(prefix) or not k.endswith(".json") for k in keys)
        or selection != "all" and len(keys) != 1
    ):
        parser.error(f"Expected distinct {source} manifest keys for {table}")
    reader = BronzeSnapshotReader(store, allowed_sources=(source,))
    pins = pin_bronze_objects(store, keys)
    if select is not None:
        pins, records = select(reader, pins, explicit=bool(args.manifest_key))
    else:
        records = reader.records(pins)

    target = f"travel.silver_v2.{table}"
    ddl_path = ROOT / f"infra/spark/sql/silver_{table}.sql"
    paths = sorted({ddl_path, Path(__file__), *map(Path, source_files)})

    def code_hashes():
        return {
            path.relative_to(ROOT).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in paths
        }

    hashes = code_hashes()
    inputs = {
        "contract_version": version,
        "bronze_pins": [asdict(pin) for pin in pins],
        "sources": hashes,
    }
    build_id = digest(inputs)
    if args.expected_build_id is not None and args.expected_build_id != build_id:
        raise ValueError("Silver build ID differs from expected build")
    rows = transform(records, build_id)
    if not rows:
        raise ValueError(f"No valid Bronze records for {table}")

    ddl = ddl_path.read_text(encoding="utf-8")
    match = re.search(rf"{table}\s*\((.*?)\)\s*USING", ddl, re.S)
    if not match:
        raise ValueError(f"Unexpected Silver DDL for {table}")
    spark = build_spark()
    frame = None
    try:
        parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(match[1])
        schema = StructType.fromJson(json.loads(parsed.json()))
        columns = schema.fieldNames()
        partitions = max(1, min(64, (len(rows) + 1999) // 2000))
        projected = [{name: row[name] for name in columns} for row in rows]
        frame = spark.createDataFrame(
            spark.sparkContext.parallelize(projected, partitions), schema,
        ).cache()
        count = frame.count()
        key = "event_sk" if table == "tourism_event" else "observation_sk"
        if count != len(rows) or frame.select(key).distinct().count() != count:
            raise ValueError(f"Silver count or key verification failed for {table}")
        result = {"status": "plan_only", "snapshot_id": None}
        if args.execute_writes:
            if code_hashes() != hashes:
                raise ValueError("Silver code or DDL changed before write")
            reader.verify(pins)
            result = write_verified(spark, frame, ddl, build_id, count, target=target)
        print(json.dumps({
            "target": target, "silver_build_id": build_id, "write_result": result,
            "row_counts": {table: count},
            "manifest_keys": [pin.manifest_key for pin in pins],
        }), flush=True)
    finally:
        if frame is not None:
            frame.unpersist()
        spark.stop()


def main() -> None:
    from pyspark.sql.types import StructType

    from scripts.smoke.spark_iceberg_smoke import build_spark

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--plan-report", type=Path,
        default=Path("artifacts/weather-silver-plan.json"),
    )
    parser.add_argument("--expected-build-id", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    plan, plan_hash = read_verified_plan(
        args.plan_report, args.expected_build_id, root,
    )
    build_id = plan["silver_build_id"]
    pins = tuple(BronzeObjectPin(**pin) for pin in plan["bronze_pins"])
    client = Minio(
        os.environ.get("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"], secure=False,
    )
    store = MinioObjectStore(client, os.environ.get("S3_BUCKET", "travel-lakehouse"))
    reader = BronzeSnapshotReader(store, allowed_sources=("open_meteo",))
    reader.verify(pins)
    mapped = []
    bronze_keys, observation_keys, daily_keys = set(), set(), set()
    for record in reader.records(pins):
        row = map_record(record, build_id)
        bronze_key = (record["batch_id"], record["source_row_index"])
        daily_key = (row["source_point_sk"], row["source_date"])
        if (
            bronze_key in bronze_keys or row["observation_sk"] in observation_keys
            or daily_key in daily_keys
        ):
            raise ValueError("Duplicate weather Bronze/Silver/source day key")
        bronze_keys.add(bronze_key)
        observation_keys.add(row["observation_sk"])
        daily_keys.add(daily_key)
        mapped.append(row)
    if len(mapped) != plan["mapped_rows"]:
        raise ValueError("Weather commit row count differs from PLAN")
    points = len({row["source_point_sk"] for row in mapped})
    if points != plan["source_point_count"]:
        raise ValueError("Weather source point count differs from PLAN")
    first = min(row["source_date"] for row in mapped).isoformat()
    last = max(row["source_date"] for row in mapped).isoformat()
    if first != plan["first_date"] or last != plan["last_date"]:
        raise ValueError("Weather source dates differ from PLAN")
    reader.verify(pins)
    ddl = (root / "infra/spark/sql/silver_weather_daily.sql").read_text(encoding="utf-8")
    match = re.search(r"weather_daily\s*\((.*?)\)\s*USING", ddl, re.S)
    if not match:
        raise ValueError("Unexpected weather DDL")
    spark = build_spark()
    frame = None
    try:
        parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(
            match.group(1)
        )
        schema = StructType.fromJson(json.loads(parsed.json()))
        columns = schema.fieldNames()
        projected = [{name: row[name] for name in columns} for row in mapped]
        partitions = max(1, min(64, (len(mapped) + 1999) // 2000))
        frame = spark.createDataFrame(
            spark.sparkContext.parallelize(projected, partitions), schema,
        ).cache()
        count = frame.count()
        if count != plan["mapped_rows"] or frame.select(
            "observation_sk"
        ).distinct().count() != count:
            raise ValueError("Weather Spark counts differ from PLAN")
        if spark.catalog.tableExists(TARGET):
            if signature(spark.table(TARGET).schema) != signature(schema):
                raise ValueError("Existing weather schema differs; inspect first")
        write_result = {
            "status": "plan_only", "snapshot_id": None,
            "spark_snapshot_verified": False,
        }
        if args.execute_writes:
            _, current_hash = read_verified_plan(
                args.plan_report, args.expected_build_id, root,
            )
            if current_hash != plan_hash:
                raise ValueError("Weather PLAN report changed; refusing write")
            reader.verify(pins)
            write_result = write_verified(spark, frame, ddl, build_id, count)
        print(json.dumps({
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "writes_authorized": args.execute_writes, "target": TARGET,
            "silver_build_id": build_id, "build_inputs": plan["build_inputs"],
            "plan_report_sha256": plan_hash,
            "writer_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "plan_verifier_sha256": hashlib.sha256(
                (root / "src/travel_intelligence/silver/weather_commit.py").read_bytes()
            ).hexdigest(),
            "mapped_rows": count, "unique_keys": len(observation_keys),
            "source_point_count": points, "first_date": first, "last_date": last,
            "spark_schema_verified": True, "ddl_schema_verified": True,
            "write_result": write_result, "trino_verified": False,
            "ready_for_dashboard": False,
            "note": "Source units/timezone remain unverified; no conversions made.",
        }, ensure_ascii=True, indent=2))
    finally:
        if frame is not None:
            frame.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
