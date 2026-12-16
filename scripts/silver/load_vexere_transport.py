"""Load one enriched Vexere Bronze snapshot into the 21-column Silver table."""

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

from scripts.ingestion import review_vexere_routes  # noqa: E402
from scripts.silver import vexere_mapping  # noqa: E402
from scripts.silver.commit_weather import table_write_lock  # noqa: E402
from scripts.silver.load_places import write_table  # noqa: E402
from scripts.smoke.spark_iceberg_smoke import build_spark  # noqa: E402
from travel_intelligence.ingestion.bronze_read import (  # noqa: E402
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_selection import open_selection, select_bronze  # noqa: E402
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore  # noqa: E402
from travel_intelligence.silver import vexere_transport  # noqa: E402

TABLE = "travel.silver_v2.vexere_transport"
DDL = ROOT / "infra/spark/sql/silver_vexere_transport.sql"


def snapshot(spark, table):
    spark.catalog.refreshTable(table)
    return int(
        spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'")
        .first()
        .snapshot_id
    )


def load(spark, args, store):
    selected = select_bronze(
        "vexere",
        args.as_of,
        manifest_keys=[args.manifest_key] if args.manifest_key else (),
        bronze_run_id=args.bronze_run_id,
    )
    (key,) = selected.keys
    with table_write_lock(spark, TABLE):
        pins = open_selection(store, "vexere", selected, args.as_of)
        manifest = json.loads(store.get(key))
        ingested = datetime.fromisoformat(manifest["ingested_at"])
        if ingested > args.as_of:
            raise ValueError("Bronze is newer than the run cutoff")
        catalog_pins, references = {}, {}
        for name in ("province", "destination"):
            table = f"travel.gold_v2.{name}"
            if not spark.catalog.tableExists(table):
                raise ValueError(f"Missing geography input {table}")
            catalog_pins[table] = snapshot(spark, table)
            references[name] = spark.read.option(
                "snapshot-id", catalog_pins[table]
            ).table(table)
        provinces = {
            r.province_id
            for r in references["province"].where("valid_to IS NULL").collect()
        }
        destinations = {
            r.destination_id: r.province_id for r in references["destination"].collect()
        }
        crosswalk_path = args.stop_crosswalk.resolve()
        crosswalk = review_vexere_routes.load_stop_crosswalk(crosswalk_path)
        reader = BronzeSnapshotReader(store, allowed_sources={"vexere"})
        rows, quality = vexere_transport.normalize_transport(
            reader.records(pins),
            manifest["input_sha256"],
            provinces,
            destinations,
            crosswalk,
        )
        files = (
            Path(__file__),
            DDL,
            Path(vexere_transport.__file__),
            Path(vexere_mapping.__file__),
            Path(review_vexere_routes.__file__),
            Path(write_table.__code__.co_filename),
            Path(table_write_lock.__wrapped__.__code__.co_filename),
            ROOT / "src/travel_intelligence/ingestion/bronze_selection.py",
            crosswalk_path,
            crosswalk_path.with_suffix(".sources.json"),
        )
        hashes = {
            p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in files
        }
        inputs = {
            "bronze_pins": [asdict(p) for p in pins],
            "geography_snapshots": catalog_pins,
            "logic": hashes,
        }
        version = (
            "sha256:"
            + hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()
        )
        if spark.catalog.tableExists(TABLE):
            current = snapshot(spark, TABLE)
            summary = (
                spark.sql(
                    f"SELECT summary FROM {TABLE}.snapshots WHERE snapshot_id={current}"
                )
                .first()
                .summary
            )
            previous = summary.get("transport.source-ingested-at")
            if previous and datetime.fromisoformat(previous) > ingested:
                raise ValueError(
                    "Refusing to replace a newer committed source snapshot"
                )
        if pin_bronze_objects(store, [key]) != pins or any(
            snapshot(spark, t) != sid for t, sid in catalog_pins.items()
        ):
            raise ValueError("Vexere inputs changed before commit; retry")
        if any(
            hashlib.sha256((ROOT / name).read_bytes()).hexdigest() != digest
            for name, digest in hashes.items()
        ):
            raise ValueError("Vexere logic/config changed before commit; retry")
        properties = {
            "silver.input-version": version,
            "silver.input-pins": json.dumps(inputs, sort_keys=True),
            "silver.as-of": args.as_of.isoformat(),
            "transport.source-ingested-at": ingested.isoformat(),
            "transport.geography-role": "requested_route_not_verified_stops",
            "transport.screening-methods": json.dumps(
                quality["screening_methods"], sort_keys=True
            ),
        }
        if args.execute_writes:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS travel.silver_v2")
        write = write_table(
            spark,
            "vexere_transport",
            rows,
            args.execute_writes,
            ddl_path=DDL,
            snapshot_properties=properties,
        )
        if write["status"] == "skipped":
            committed = (
                spark.sql(
                    f"SELECT summary FROM {TABLE}.snapshots "
                    f"WHERE snapshot_id={write['snapshot_id']}"
                )
                .first()
                .summary
            )
            version = committed["silver.input-version"]
            inputs = json.loads(committed["silver.input-pins"])
            print("Thành công, không có dữ liệu mới được cập nhật", flush=True)
        return {
            "target": TABLE,
            "writes_authorized": args.execute_writes,
            "input_version": version,
            "input_pins": inputs,
            "as_of": args.as_of.isoformat(),
            "manifest_key": key,
            "bronze_run_id": selected.run_id,
            "write": write,
            "row_counts": {"vexere_transport": len(rows)},
            "quality": quality,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-key", default="")
    parser.add_argument("--bronze-run-id")
    parser.add_argument(
        "--stop-crosswalk",
        type=Path,
        default=ROOT / "configs/geography/vexere_stop_crosswalk_v1.csv",
    )
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    args.as_of = args.as_of or datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
    if args.as_of.utcoffset() is None:
        parser.error("--as-of needs a timezone")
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
