"""Append verified missing daily keys under the existing Iceberg writer lock."""

import argparse
import hashlib
import json
import os
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

from scripts.silver.commit_weather import signature, table_write_lock  # noqa: E402
from scripts.silver.load_places import table_definition  # noqa: E402
from scripts.smoke.spark_iceberg_smoke import build_spark  # noqa: E402
from travel_intelligence.ingestion import google_trends_daily as daily  # noqa: E402
from travel_intelligence.ingestion.bronze_read import pin_bronze_objects  # noqa: E402
from travel_intelligence.ingestion.osm import object_store  # noqa: E402

DDL = ROOT / "infra/spark/sql/silver_google_trends_daily.sql"


def snapshot(spark, table):
    spark.catalog.refreshTable(table)
    row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()
    return int(row.snapshot_id) if row else None


def load(spark, args):
    from pyspark.sql import functions as F

    selected, scope = daily.capture_index(args.as_of, current_run_id=args.run_id)
    if args.start_date or args.end_date or args.province_id:
        scope = daily.scope_for(
            args.as_of, args.start_date, args.end_date, args.province_id
        )
    ddl, schema = table_definition(spark, "google_trends_daily", DDL)
    store = object_store()
    with table_write_lock(spark, daily.TABLE):
        if args.execute_writes:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS travel.silver_v2")
            spark.sql(ddl)
        if scope is None:
            raise ValueError(
                "No daily Bronze capture/scope; materialize the Bronze asset first"
            )
        geo_pins, catalog = {}, {}
        for name, columns in (
            ("province", ["province_id", "name"]),
            (
                "destination",
                ["destination_id", "province_id", "name", "destination_type"],
            ),
        ):
            table = f"travel.gold_v2.{name}"
            if not spark.catalog.tableExists(table):
                raise ValueError(f"Missing {table}")
            sid = snapshot(spark, table)
            geo_pins[table] = sid
            frame = spark.read.option("snapshot-id", sid).table(table)
            if name == "province":
                frame = frame.where("valid_to IS NULL")
            catalog[name] = [r.asDict() for r in frame.select(columns).collect()]
        targets = daily.targets_from_catalog(catalog, scope["province_ids"])
        pins = pin_bronze_objects(store, [p.manifest_key for p in selected])
        if pins != tuple(sorted(selected, key=lambda p: p.manifest_key)):
            raise ValueError(
                "Daily Bronze no longer matches its published integrity pins"
            )
        # Keep publication order, so later captures never replace accepted source values.
        rows, quality = daily.read_daily(store, selected, catalog, scope, args.as_of)
        incoming = spark.createDataFrame(rows, schema)
        exists = spark.catalog.tableExists(daily.TABLE)
        if exists and signature(spark.table(daily.TABLE).schema) != signature(schema):
            raise ValueError("Existing daily table has an incompatible schema")
        before = snapshot(spark, daily.TABLE) if exists else None
        current = (
            spark.read.option("snapshot-id", before).table(daily.TABLE)
            if before is not None
            else spark.createDataFrame([], schema)
        )
        before_count = current.count()
        if signature(current.schema) != signature(schema):
            raise ValueError("Existing daily table has an incompatible schema")
        if current.groupBy(*daily.KEY).count().where("count > 1").limit(1).count():
            raise ValueError("Existing daily table has duplicate logical keys")
        if (
            current.where("source_is_partial IS NULL OR source_is_partial")
            .limit(1)
            .count()
        ):
            raise ValueError("Existing daily table contains unfinalized points")
        additions = incoming.join(
            current.select(*daily.KEY), list(daily.KEY), "left_anti"
        ).select(schema.names).cache()
        count = additions.count()
        wanted = daily.expected_keys(targets, scope)
        already = {
            daily.row_key(r.asDict())
            for r in current.where(
                F.col("observation_date").between(
                    date.fromisoformat(scope["start_date"]),
                    date.fromisoformat(scope["end_date"]),
                )
            )
            .select(*daily.KEY)
            .collect()
        }
        remaining = wanted - already - {daily.row_key(r) for r in rows}
        files = [
            Path(__file__),
            DDL,
            Path(daily.__file__),
            ROOT / "src/travel_intelligence/ingestion/google_trends.py",
            ROOT / "src/travel_intelligence/ingestion/bronze_selection.py",
        ]
        hashes = {
            p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in files
        }
        inputs = {
            "bronze_pins": daily.pins_metadata(selected),
            "geography_snapshots": geo_pins,
            "logic": hashes,
            "previous_snapshot": before,
            "scope": scope,
        }
        version = "sha256:" + hashlib.sha256(
            json.dumps(inputs, sort_keys=True).encode()
        ).hexdigest()
        if any(snapshot(spark, t) != sid for t, sid in geo_pins.items()):
            raise ValueError("Geography changed before daily commit; retry")
        if pin_bronze_objects(store, [p.manifest_key for p in selected]) != pins or any(
            hashlib.sha256((ROOT / p).read_bytes()).hexdigest() != h
            for p, h in hashes.items()
        ):
            raise ValueError("Daily Bronze/logic changed before commit; retry")
        if count and args.execute_writes:
            writer = additions.coalesce(1).writeTo(daily.TABLE)
            properties = {
                "silver.input-version": version,
                "silver.input-pins": json.dumps(inputs, sort_keys=True),
                "silver.as-of": args.as_of.isoformat(),
                "trends.cross-window-comparable": "false",
            }
            for k, v in properties.items():
                writer = writer.option(f"snapshot-property.{k}", v)
            writer.append()
            spark.catalog.refreshTable(daily.TABLE)
            committed = spark.table(daily.TABLE)
            if (
                additions.exceptAll(committed.select(schema.names)).limit(1).count()
                or committed.groupBy(*daily.KEY)
                .count()
                .where("count>1")
                .limit(1)
                .count()
                or committed.count() != before_count + count
            ):
                raise ValueError(
                    "Daily post-commit verification failed; inspect before retry"
                )
        after = snapshot(spark, daily.TABLE) if args.execute_writes else before
        if args.execute_writes and not count and after is not None:
            summary = (
                spark.sql(
                    f"SELECT summary FROM {daily.TABLE}.snapshots WHERE snapshot_id={after}"
                )
                .first()
                .summary
            )
            version = summary["silver.input-version"]
            inputs = json.loads(summary["silver.input-pins"])
            print("Thành công, không có dữ liệu mới được cập nhật", flush=True)
        elif not rows and remaining:
            raise ValueError("No finalized daily Bronze points; missing dates remain")
        additions.unpersist()
        return {
            "row_counts": {"google_trends_daily": len(wanted - remaining)},
            "rows_updated": count if args.execute_writes else 0,
            "status": ("written" if count else "skipped")
            if args.execute_writes
            else "planned",
            "snapshot_id": after,
            "input_version": version,
            "input_pins": inputs,
            "scope": scope,
            "missing_days_after": len(remaining),
            "quality": quality,
            "writes_authorized": args.execute_writes,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--run-id")
    parser.add_argument("--start-date", default="")
    parser.add_argument("--end-date", default="")
    parser.add_argument("--province-id", action="append", default=[])
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    args.as_of = args.as_of or datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
    if args.as_of.utcoffset() is None:
        parser.error("as_of requires a timezone")
    args.as_of = args.as_of.astimezone(ZoneInfo("Asia/Ho_Chi_Minh"))
    os.environ.update(
        SPARK_DRIVER_PORT="0",
        SPARK_BLOCK_MANAGER_PORT="0",
        SPARK_APPLICATION_CORES="1",
        SPARK_EXECUTOR_CORES="1",
        SPARK_EXECUTOR_MEMORY="768m",
    )
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    try:
        print(json.dumps(load(spark, args), ensure_ascii=False, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
