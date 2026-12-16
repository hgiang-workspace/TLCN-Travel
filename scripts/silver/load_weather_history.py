"""Append missing native weather point-days into the nine-column Iceberg table."""

import argparse
import hashlib
import json
import os
import sys
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

from scripts.silver.commit_weather import signature, table_write_lock  # noqa: E402
from scripts.silver.load_google_trends_daily import snapshot  # noqa: E402
from scripts.silver.load_places import table_definition  # noqa: E402
from scripts.smoke.spark_iceberg_smoke import build_spark  # noqa: E402
from travel_intelligence.ingestion import weather_history as history  # noqa: E402
from travel_intelligence.ingestion.bronze_read import pin_bronze_objects  # noqa: E402
from travel_intelligence.ingestion.osm import object_store  # noqa: E402

DDL = ROOT / "infra/spark/sql/silver_weather_history.sql"


def load(spark, args):
    pins, scope = history.capture_index(args.as_of, current_run_id=args.run_id)
    if args.start_date or args.end_date or args.province_id:
        scope = history.scope_for(
            args.as_of, args.start_date, args.end_date, args.province_id
        )
    ddl, schema = table_definition(spark, "weather_history", DDL)
    store = object_store()
    with table_write_lock(spark, history.TABLE):
        if args.execute_writes:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS travel.silver_v2")
            spark.sql(ddl)
        if scope is None:
            raise ValueError(
                "Missing weather Bronze scope; materialize the Bronze asset first"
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
            geo_pins[table] = snapshot(spark, table)
            frame = spark.read.option("snapshot-id", geo_pins[table]).table(table)
            if name == "province":
                frame = frame.where("valid_to IS NULL")
            catalog[name] = [r.asDict() for r in frame.select(columns).collect()]
        verified_pins = pin_bronze_objects(store, [p.manifest_key for p in pins])
        if verified_pins != tuple(sorted(pins, key=lambda p: p.manifest_key)):
            raise ValueError(
                "Weather Bronze no longer matches its stored integrity pins"
            )
        rows = history.read_history(store, pins, catalog, scope, args.as_of)
        targets = history.targets_from_catalog(catalog)
        selected = [
            t
            for t in targets
            if not scope["province_ids"] or t["province_id"] in scope["province_ids"]
        ]
        expected = history.expected_keys(selected, scope)
        before = (
            snapshot(spark, history.TABLE)
            if spark.catalog.tableExists(history.TABLE)
            else None
        )
        if spark.catalog.tableExists(history.TABLE) and signature(
            spark.table(history.TABLE).schema
        ) != signature(schema):
            raise ValueError("Existing weather history schema differs")
        current = (
            spark.read.option("snapshot-id", before).table(history.TABLE)
            if before is not None
            else spark.createDataFrame([], schema)
        )
        count_before = current.count()
        if current.groupBy(*history.KEY).count().where("count>1").limit(1).count():
            raise ValueError("Existing weather history has duplicate province-days")
        target_map = {t["province_id"]: t for t in targets}
        for r in (
            current.select("province_id", "destination_id", "latitude", "longitude")
            .distinct()
            .collect()
        ):
            t = target_map.get(r.province_id)
            if t is None or any(
                r[k] != t[k] for k in ("destination_id", "latitude", "longitude")
            ):
                raise ValueError(
                    "Existing weather history uses a different source point/catalog; inspect before changing it"
                )
        incoming = spark.createDataFrame(rows, schema)
        additions = (
            incoming.join(current.select(*history.KEY), list(history.KEY), "left_anti")
            .select(schema.names)
            .cache()
        )
        count = additions.count()
        existing = {
            history.row_key(r.asDict()) for r in current.select(*history.KEY).collect()
        }
        missing = expected - existing - {history.row_key(r) for r in rows}
        files = [
            Path(__file__),
            DDL,
            Path(history.__file__),
            history.COORDINATES,
            ROOT / "src/travel_intelligence/ingestion/open_meteo_request.py",
            ROOT / "src/travel_intelligence/ingestion/open_meteo_capture.py",
            ROOT / "src/travel_intelligence/ingestion/weather_archive.py",
            ROOT / "src/travel_intelligence/silver/weather_archive.py",
            ROOT / "src/travel_intelligence/silver/weather.py",
            ROOT / "src/travel_intelligence/ingestion/tripadvisor.py",
            ROOT / "src/travel_intelligence/ingestion/adapters.py",
            ROOT / "scripts/silver/commit_weather.py",
        ]
        hashes = {
            p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in files
        }
        inputs = {
            "bronze_pins": [asdict(p) for p in pins],
            "geography_snapshots": geo_pins,
            "logic": hashes,
            "previous_snapshot": before,
            "scope": scope,
        }
        version = history.fingerprint(inputs)
        if (
            any(snapshot(spark, t) != sid for t, sid in geo_pins.items())
            or pin_bronze_objects(store, [p.manifest_key for p in pins])
            != verified_pins
            or any(
                hashlib.sha256((ROOT / p).read_bytes()).hexdigest() != h
                for p, h in hashes.items()
            )
        ):
            raise ValueError("Weather inputs/logic changed before commit; retry")
        if count and args.execute_writes:
            writer = additions.coalesce(1).writeTo(history.TABLE)
            for key, value in {
                "silver.input-version": version,
                "silver.input-pins": json.dumps(inputs, sort_keys=True),
                "silver.as-of": args.as_of.isoformat(),
                "weather.model": "era5",
                "weather.coordinate-basis": "requested_source_point",
            }.items():
                writer = writer.option(f"snapshot-property.{key}", value)
            writer.append()
            spark.catalog.refreshTable(history.TABLE)
            committed = spark.table(history.TABLE)
            if (
                committed.count() != count_before + count
                or additions.exceptAll(committed.select(schema.names)).limit(1).count()
                or committed.groupBy(*history.KEY)
                .count()
                .where("count>1")
                .limit(1)
                .count()
            ):
                raise ValueError(
                    "Weather post-commit verification failed; inspect before retry"
                )
        after = snapshot(spark, history.TABLE) if args.execute_writes else before
        if not count and after is not None:
            summary = (
                spark.sql(
                    f"SELECT summary FROM {history.TABLE}.snapshots WHERE snapshot_id={after}"
                )
                .first()
                .summary
            )
            version = summary["silver.input-version"]
            inputs = json.loads(summary["silver.input-pins"])
            print("Thành công, không có dữ liệu mới được cập nhật", flush=True)
        elif not rows and missing:
            raise ValueError("No verified weather days; missing dates remain")
        additions.unpersist()
        return {
            "row_counts": {"weather_history": len(expected - missing)},
            "rows_updated": count if args.execute_writes else 0,
            "status": ("written" if count else "skipped")
            if args.execute_writes
            else "planned",
            "snapshot_id": after,
            "input_version": version,
            "input_pins": inputs,
            "scope": scope,
            "missing_days_after": len(missing),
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
        print(json.dumps(load(spark, args), sort_keys=True, ensure_ascii=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
