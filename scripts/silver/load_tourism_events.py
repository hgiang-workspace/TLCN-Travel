"""Load the enriched event snapshot into the minimal eleven-column Silver table."""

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

from minio import Minio  # noqa: E402

from scripts.silver.commit_weather import table_write_lock  # noqa: E402
from scripts.silver.load_places import current_snapshot, write_table  # noqa: E402
from scripts.smoke.spark_iceberg_smoke import build_spark  # noqa: E402
from travel_intelligence.ingestion.bronze_read import (  # noqa: E402
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_selection import open_selection, select_bronze  # noqa: E402
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore  # noqa: E402
from travel_intelligence.silver import events, places  # noqa: E402

TABLE = "travel.silver_v2.tourism_events"
DDL = ROOT / "infra/spark/sql/silver_tourism_events.sql"


def load(spark, args, store):
    selected = select_bronze(
        "tourism_events",
        args.as_of,
        manifest_keys=args.manifest_key,
        bronze_run_id=args.bronze_run_id,
    )
    with table_write_lock(spark, TABLE):
        pins = open_selection(store, "tourism_events", selected, args.as_of)
        (key,) = selected.keys
        manifest = json.loads(store.get(key))
        ingested = datetime.fromisoformat(manifest["ingested_at"])
        snapshots, references = {}, {}
        for name in ("province", "destination"):
            target = f"travel.gold_v2.{name}"
            if not spark.catalog.tableExists(target):
                raise ValueError(f"Missing {target}; materialize geography first")
            spark.catalog.refreshTable(target)
            snapshots[target] = current_snapshot(spark, target)
            references[name] = spark.read.option(
                "snapshot-id", snapshots[target]
            ).table(target)
        provinces = {
            r.province_id
            for r in references["province"].where("valid_to IS NULL").collect()
        }
        destinations = {
            r.destination_id: r.province_id for r in references["destination"].collect()
        }
        reader = BronzeSnapshotReader(store, allowed_sources={"tourism_events"})
        rows, quality = events.normalize_events(
            reader.records(pins), provinces, destinations
        )
        files = (
            Path(__file__),
            DDL,
            Path(events.__file__),
            Path(places.__file__),
            ROOT / "src/travel_intelligence/ingestion/bronze_selection.py",
            Path(write_table.__code__.co_filename),
            Path(table_write_lock.__wrapped__.__code__.co_filename),
        )
        hashes = {
            p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in files
        }
        inputs = {
            "bronze_pins": [asdict(p) for p in pins],
            "geography_snapshots": snapshots,
            "logic": hashes,
        }
        version = (
            "sha256:"
            + hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()
        )
        if spark.catalog.tableExists(TABLE):
            spark.catalog.refreshTable(TABLE)
            sid = current_snapshot(spark, TABLE)
            previous = (
                spark.sql(
                    f"SELECT summary FROM {TABLE}.snapshots WHERE snapshot_id={sid}"
                )
                .first()
                .summary
            )
            previous_ingested = previous.get("events.source-ingested-at")
            if (
                previous_ingested
                and datetime.fromisoformat(previous_ingested) > ingested
            ):
                raise ValueError("Refusing to overwrite a newer event snapshot")
        if pin_bronze_objects(store, [key]) != pins or any(
            current_snapshot(spark, t) != sid for t, sid in snapshots.items()
        ):
            raise ValueError("Event inputs changed before commit; retry")
        if any(
            hashlib.sha256(p.read_bytes()).hexdigest()
            != hashes[p.relative_to(ROOT).as_posix()]
            for p in files
        ):
            raise ValueError("Event logic changed before commit; retry")
        if args.execute_writes:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS travel.silver_v2")
        write = write_table(
            spark,
            "tourism_events",
            rows,
            args.execute_writes,
            ddl_path=DDL,
            snapshot_properties={
                "silver.input-version": version,
                "silver.input-pins": json.dumps(inputs, sort_keys=True),
                "silver.as-of": args.as_of.isoformat(),
                "events.source-ingested-at": ingested.isoformat(),
                "events.date-precision": "unverified",
            },
        )
        if write["status"] == "skipped":
            committed = (
                spark.sql(
                    f"SELECT summary FROM {TABLE}.snapshots WHERE snapshot_id={write['snapshot_id']}"
                )
                .first()
                .summary
            )
            version = committed["silver.input-version"]
            inputs = json.loads(committed["silver.input-pins"])
            print("Thành công, không có dữ liệu mới được cập nhật", flush=True)
        return {
            "target": TABLE,
            "row_counts": {"tourism_events": len(rows)},
            "quality": quality,
            "write": write,
            "manifest_key": key,
            "bronze_run_id": selected.run_id,
            "input_version": version,
            "input_pins": inputs,
            "as_of": args.as_of.isoformat(),
            "writes_authorized": args.execute_writes,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-key", action="append", default=[])
    parser.add_argument("--bronze-run-id")
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    args.as_of = args.as_of or datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
    if args.as_of.utcoffset() is None:
        parser.error("as_of must include a timezone")
    client = Minio(
        os.environ["MINIO_ENDPOINT"],
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    store = MinioObjectStore(
        client, os.environ.get("BRONZE_BUCKET", "travel-lakehouse")
    )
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
        print(json.dumps(load(spark, args, store), ensure_ascii=False, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
