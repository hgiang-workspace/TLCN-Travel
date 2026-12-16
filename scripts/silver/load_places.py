"""Load business-only Silver places from explicitly configured Bronze batches."""

import argparse
import hashlib
import json
import os
import re
import sys
from dataclasses import asdict
from datetime import datetime
from itertools import chain
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

from minio import Minio  # noqa: E402

from scripts.silver.commit_weather import signature, table_write_lock  # noqa: E402
from scripts.smoke.spark_iceberg_smoke import build_spark  # noqa: E402
from travel_intelligence.ingestion.bronze_read import (  # noqa: E402
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_selection import open_selection, select_bronze  # noqa: E402
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore  # noqa: E402
from travel_intelligence.silver.places import TABLES, normalize  # noqa: E402

DDL_PATH = ROOT / "infra/spark/sql/silver_places.sql"


def read_bronze(source, manifest_keys, as_of, bronze_run_id=None):
    selected = select_bronze(
        source, as_of, manifest_keys=manifest_keys, bronze_run_id=bronze_run_id
    )
    keys = list(selected.keys)
    client = Minio(
        os.environ["MINIO_ENDPOINT"],
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
    )
    store = MinioObjectStore(client, os.getenv("BRONZE_BUCKET", "travel-lakehouse"))
    pins = open_selection(store, source, selected, as_of)
    reader = BronzeSnapshotReader(store, allowed_sources=(source,))
    return reader.records(pins), keys, pins, store, selected


def table_definition(spark, table, ddl_path=DDL_PATH):
    from pyspark.sql.types import StructType

    ddl = ddl_path.read_text(encoding="utf-8")
    match = re.search(
        rf"CREATE TABLE IF NOT EXISTS travel\.silver_v2\.{table}\s*"
        r"\((.*?)\)\s*USING iceberg\s*TBLPROPERTIES\s*\(.*?\);",
        ddl,
        re.S,
    )
    if not match:
        raise ValueError(f"Missing DDL for {table}")
    parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(match[1])
    return match[0], StructType.fromJson(json.loads(parsed.json()))


def different(left, right):
    return bool(
        left.exceptAll(right).limit(1).count() or right.exceptAll(left).limit(1).count()
    )


def write_table(
    spark,
    table,
    rows,
    execute,
    *,
    ddl_path=DDL_PATH,
    partitions=1,
    snapshot_properties=None,
):
    from pyspark.sql import functions as F

    target = f"travel.silver_v2.{table}"
    ddl, schema = table_definition(spark, table, ddl_path)
    if any(set(row) != set(schema.names) for row in rows):
        raise ValueError(f"Unexpected business columns for {target}")
    data = spark.sparkContext.parallelize(rows, partitions) if partitions > 1 else rows
    expected = spark.createDataFrame(data, schema).coalesce(partitions)
    parents = {
        "tripadvisor_review": ("tripadvisor_place", "place_id"),
        "tiktok_comments": ("tiktok_videos", "video_id"),
    }
    if table in parents:
        parent_name, key = parents[table]
        parent = f"travel.silver_v2.{parent_name}"
        if not spark.catalog.tableExists(parent):
            raise ValueError(f"Materialize {parent_name} before {table}")
        if (
            expected.select(key)
            .distinct()
            .join(spark.table(parent).select(key), key, "left_anti")
            .limit(1)
            .count()
        ):
            raise ValueError(f"{table}.{key} is absent from {parent_name}")
    exists = spark.catalog.tableExists(target)
    changed = True
    if exists:
        spark.catalog.refreshTable(target)
        current = spark.table(target)
        if signature(current.schema) != signature(schema):
            raise ValueError(f"Existing {target} has an incompatible schema")
        changed = different(current.select(schema.names), expected)
    if not execute:
        return {"status": "would_write" if changed else "unchanged", "rows": len(rows)}
    if changed:
        if not exists:
            spark.sql(ddl)
        writer = expected.writeTo(target)
        for key, value in (snapshot_properties or {}).items():
            writer = writer.option(f"snapshot-property.{key}", str(value))
        writer.overwrite(F.lit(True))
        spark.catalog.refreshTable(target)
        if different(spark.table(target).select(schema.names), expected):
            raise ValueError(f"Post-write contents differ for {target}")
    snapshot = spark.sql(
        f"SELECT snapshot_id FROM {target}.refs WHERE name='main'"
    ).first()
    return {
        "status": "written" if changed else "skipped",
        "rows": len(rows),
        "rows_updated": len(rows) if changed else 0,
        "snapshot_id": int(snapshot.snapshot_id) if snapshot else None,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=TABLES, required=True)
    parser.add_argument("--table", choices=[t for ts in TABLES.values() for t in ts])
    parser.add_argument("--manifest-key", action="append", default=[])
    parser.add_argument("--bronze-run-id")
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    args = parser.parse_args()
    selected = [args.table] if args.table else list(TABLES[args.source])
    if not set(selected) <= set(TABLES[args.source]):
        parser.error("--table does not belong to --source")
    as_of = args.as_of or datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
    if as_of.utcoffset() is None:
        parser.error("--as-of must include a timezone")
    records, keys, pins, store, selection = read_bronze(
        args.source, args.manifest_key, as_of, args.bronze_run_id
    )
    if args.source in {"tiktok", "booking"}:
        if args.source == "tiktok" and len(keys) != 1:
            parser.error("Select one complete TikTok Bronze snapshot")
        for key in keys:
            manifest = json.loads(store.get(key))
            if datetime.fromisoformat(manifest["ingested_at"]) > as_of:
                parser.error(
                    f"{args.source} Bronze snapshot is newer than the run cutoff"
                )
    # Independent small drivers can share the existing worker without fixed ports.
    os.environ["SPARK_DRIVER_PORT"] = "0"
    os.environ["SPARK_BLOCK_MANAGER_PORT"] = "0"
    os.environ["SPARK_APPLICATION_CORES"] = "1"
    os.environ["SPARK_EXECUTOR_CORES"] = "1"
    os.environ["SPARK_EXECUTOR_MEMORY"] = "768m"
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    try:
        if args.source in {"tiktok", "booking"}:
            report = load_scoped_source(
                spark, args, selected, records, keys, pins, store, as_of
            )
            report["bronze_run_id"] = selection.run_id
            print(json.dumps(report, ensure_ascii=False, sort_keys=True))
            return
        provinces = {
            r.province_id for r in spark.table("travel.gold_v2.province").collect()
        }
        destinations = {
            r.destination_id: r.province_id
            for r in spark.table("travel.gold_v2.destination").collect()
        }
        tables, report = normalize(records, args.source, provinces, destinations)
        if args.execute_writes:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS travel.silver_v2")
        with table_write_lock(spark, f"travel.silver_v2.{args.source}"):
            writes = {
                table: write_table(spark, table, tables[table], args.execute_writes)
                for table in selected
            }
        print(
            json.dumps(
                {
                    **report,
                    "source": args.source,
                    "bronze_run_id": selection.run_id,
                    "manifest_keys": keys,
                    "row_counts": {table: len(tables[table]) for table in selected},
                    "writes": writes,
                    "writes_authorized": args.execute_writes,
                },
                ensure_ascii=False,
                sort_keys=True,
            )
        )
    finally:
        spark.stop()


def current_snapshot(spark, table):
    return int(
        spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'")
        .first()
        .snapshot_id
    )


def load_scoped_source(spark, args, selected, records, keys, pins, store, as_of):
    with table_write_lock(spark, f"travel.silver_v2.{args.source}"):
        snapshots, references = {}, {}
        for table in ("province", "destination"):
            target = f"travel.gold_v2.{table}"
            if not spark.catalog.tableExists(target):
                raise ValueError(f"Missing {target}; materialize geography first")
            spark.catalog.refreshTable(target)
            snapshots[target] = current_snapshot(spark, target)
            references[table] = spark.read.option(
                "snapshot-id", snapshots[target]
            ).table(target)
        province_rows = references["province"].where("valid_to IS NULL").collect()
        destination_rows = references["destination"].collect()
        provinces = {r.province_id for r in province_rows}
        destinations = {r.destination_id: r.province_id for r in destination_rows}
        options = {}
        if args.source == "booking":
            records = iter(records)
            first = next(records, None)
            if first is None:
                raise ValueError("Booking Bronze is empty")
            stay = json.loads(first["payload_json"])["stay"]
            checkin = datetime.fromisoformat(stay["checkin"])
            checkout = datetime.fromisoformat(stay["checkout"])
            if (
                stay["group_adults"] != 2
                or stay["no_rooms"] != 1
                or stay["group_children"] != 0
                or stay["children_ages"]
                or checkin.weekday() != 5
                or checkout.weekday() != 6
                or (checkout - checkin).days != 1
            ):
                raise ValueError(
                    "Booking price context must be two adults, one room, Saturday–Sunday, no children"
                )
            records = chain([first], records)
            options = {
                "booking_catalog": (
                    [r.asDict() for r in province_rows],
                    [r.asDict() for r in destination_rows],
                ),
                "stay_context": stay,
            }
        tables, report = normalize(
            records, args.source, provinces, destinations, **options
        )
        sources = (
            Path(__file__),
            ROOT / "src/travel_intelligence/silver/places.py",
            ROOT / "src/travel_intelligence/ingestion/tiktok_geography.py",
            ROOT / "src/travel_intelligence/ingestion/bronze_selection.py",
            DDL_PATH,
        )
        if args.source == "booking":
            sources += (
                ROOT / "src/travel_intelligence/silver/province.py",
                ROOT / "src/travel_intelligence/ingestion/booking.py",
                ROOT / "configs/geography/province_aliases.yaml",
            )
        hashes = {
            p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sources
        }
        inputs = {
            "bronze_pins": [asdict(p) for p in pins],
            "geography_snapshots": snapshots,
            "logic": hashes,
        }
        if args.source == "booking":
            inputs["stay_context"] = options["stay_context"]
        version = (
            "sha256:"
            + hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()
        )
        if args.execute_writes:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS travel.silver_v2")
        if any(
            current_snapshot(spark, table) != value
            for table, value in snapshots.items()
        ):
            raise ValueError("Geography changed during source normalization; retry")
        if pin_bronze_objects(store, keys) != pins or any(
            hashlib.sha256(p.read_bytes()).hexdigest()
            != hashes[p.relative_to(ROOT).as_posix()]
            for p in sources
        ):
            raise ValueError("Bronze or normalization logic changed before commit")
        properties = {
            "silver.input-version": version,
            "silver.input-pins": json.dumps(inputs, sort_keys=True),
            "silver.as-of": as_of.isoformat(),
        }
        writes = {}
        for table in selected:
            if table == "tiktok_comments":
                parent = "travel.silver_v2.tiktok_videos"
                if not spark.catalog.tableExists(parent):
                    raise ValueError("Materialize tiktok_videos before tiktok_comments")
                _, schema = table_definition(spark, "tiktok_videos")
                expected = spark.createDataFrame(tables["tiktok_videos"], schema)
                spark.catalog.refreshTable(parent)
                if different(spark.table(parent).select(schema.names), expected):
                    raise ValueError(
                        "Materialize tiktok_videos from the same Bronze snapshot first"
                    )
            writes[table] = write_table(
                spark,
                table,
                tables[table],
                args.execute_writes,
                snapshot_properties=properties,
            )
        if all(w["status"] == "skipped" for w in writes.values()):
            committed = (
                spark.sql(
                    f"SELECT summary FROM travel.silver_v2.{selected[0]}.snapshots "
                    f"WHERE snapshot_id={writes[selected[0]]['snapshot_id']}"
                )
                .first()
                .summary
            )
            version = committed["silver.input-version"]
            inputs = json.loads(committed["silver.input-pins"])
            if args.source == "booking":
                report["stay_context"] = inputs["stay_context"]
            print("Thành công, không có dữ liệu mới được cập nhật", flush=True)
        return {
            **report,
            "source": args.source,
            "manifest_keys": keys,
            "input_version": version,
            "input_pins": inputs,
            "as_of": as_of.isoformat(),
            "row_counts": {table: len(tables[table]) for table in selected},
            "writes": writes,
            "writes_authorized": args.execute_writes,
        }


if __name__ == "__main__":
    main()
