"""Materialize one MIA Silver table from a complete Bronze observation batch."""

import argparse
import json
import os
import sys
from dataclasses import asdict
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "src")]

from scripts.silver.commit_weather import table_write_lock  # noqa: E402
from scripts.silver.load_googlemap import digest, file_versions, snapshot_ids  # noqa: E402
from scripts.silver.load_places import read_bronze, write_table  # noqa: E402
from scripts.smoke.spark_iceberg_smoke import build_spark  # noqa: E402
from travel_intelligence.ingestion import mia as raw  # noqa: E402
from travel_intelligence.ingestion.bronze_read import pin_bronze_objects  # noqa: E402
from travel_intelligence.silver import blog, mia  # noqa: E402

DDL = ROOT / "infra/spark/sql/silver_mia.sql"


def load(spark, args):
    records, keys, pins, store, _ = read_bronze("mia", args.manifest_key, args.as_of)
    ingested = json.loads(store.get(keys[0]))["ingested_at"]
    target = f"travel.silver_v2.{args.table}"
    province, destination = "travel.gold_v2.province", "travel.gold_v2.destination"
    files = [
        Path(__file__),
        DDL,
        Path(raw.__file__),
        Path(mia.__file__),
        Path(blog.__file__),
        Path(write_table.__code__.co_filename),
        Path(table_write_lock.__wrapped__.__code__.co_filename),
        ROOT / "src/travel_intelligence/silver/normalization.py",
        ROOT / "src/travel_intelligence/silver/places.py",
        ROOT / "src/travel_intelligence/ingestion/bronze_selection.py",
    ]
    snapshots = snapshot_ids(spark, (province, destination))
    inputs = dict(
        table=args.table,
        bronze_pins=[asdict(p) for p in pins],
        snapshots=snapshots,
        logic=file_versions(files),
    )
    if args.table == "mia_articles_chunk":
        inputs.update(chunk_size=args.chunk_size, chunk_overlap=args.chunk_overlap)
    version = "sha256:" + digest(inputs)
    with table_write_lock(spark, target):
        previous = None
        if spark.catalog.tableExists(target):
            spark.catalog.refreshTable(target)
            previous = spark.sql(
                f"SELECT snapshot_id, summary FROM {target}.snapshots "
                "WHERE snapshot_id IN "
                f"(SELECT snapshot_id FROM {target}.refs WHERE name='main')"
            ).first()
        if previous and datetime.fromisoformat(
            previous.summary["mia.ingested"]
        ) > datetime.fromisoformat(ingested):
            raise ValueError("Refusing to replace newer MIA data with older Bronze")
        unchanged = previous and previous.summary.get("silver.input-version") == version
        if not unchanged:
            provinces = {
                r.province_id
                for r in spark.read.option("snapshot-id", snapshots[province])
                .table(province)
                .where("valid_to IS NULL")
                .collect()
            }
            destinations = {
                r.destination_id: r.province_id
                for r in spark.read.option("snapshot-id", snapshots[destination])
                .table(destination)
                .collect()
            }
            tables, quality = mia.normalize(
                records,
                provinces,
                destinations,
                table=args.table,
                chunk_size=args.chunk_size,
                chunk_overlap=args.chunk_overlap,
            )
        if (
            pin_bronze_objects(store, keys) != pins
            or snapshot_ids(spark, snapshots) != snapshots
            or file_versions(files) != inputs["logic"]
        ):
            raise ValueError("MIA inputs changed during processing, retry")
        if unchanged:
            write = dict(
                status="skipped",
                snapshot_id=previous.snapshot_id,
                rows=int(previous.summary["total-records"]),
                rows_updated=0,
            )
            quality = json.loads(previous.summary["mia.quality"])
        else:
            write = write_table(
                spark,
                args.table,
                tables[args.table],
                args.execute_writes,
                ddl_path=DDL,
                partitions=8,
                snapshot_properties={
                    "silver.input-version": version,
                    "silver.input-pins": json.dumps(inputs, sort_keys=True),
                    "mia.ingested": ingested,
                    "mia.quality": json.dumps(quality),
                    "silver.as-of": args.as_of.isoformat(),
                },
            )
            if write["status"] == "skipped":
                version = previous.summary["silver.input-version"]
                inputs = json.loads(previous.summary["silver.input-pins"])
        write.update(input_version=version, input_pins=inputs)
        return dict(
            row_counts={args.table: write["rows"]},
            writes={args.table: write},
            quality=quality,
            as_of=args.as_of.isoformat(),
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-key", required=True, action="append", default=[])
    parser.add_argument("--table", choices=mia.TABLES, required=True)
    parser.add_argument("--as-of", required=True, type=datetime.fromisoformat)
    parser.add_argument("--chunk-size", type=int, default=blog.CHUNK_SIZE)
    parser.add_argument("--chunk-overlap", type=int, default=blog.CHUNK_OVERLAP)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    if args.as_of.utcoffset() is None:
        parser.error("as_of must include a timezone")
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
