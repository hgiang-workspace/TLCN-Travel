"""Materialize clean blog chunks and destination links from Bronze."""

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

from scripts.silver.commit_weather import table_write_lock  # noqa: E402
from scripts.silver.load_places import (  # noqa: E402
    current_snapshot,
    different,
    read_bronze,
    table_definition,
    write_table,
)
from scripts.smoke.spark_iceberg_smoke import build_spark  # noqa: E402
from travel_intelligence.ingestion import blog as raw_blog  # noqa: E402
from travel_intelligence.ingestion.bronze_read import pin_bronze_objects  # noqa: E402
from travel_intelligence.silver import blog  # noqa: E402

DDL = ROOT / "infra/spark/sql/silver_blog.sql"
PARENT = "travel.silver_v2.blog_articles_chunk"
GROUP_LOCK = "travel.silver_v2.blog_pipeline"


def load(spark, args):
    records, keys, pins, store, selected = read_bronze(
        "blog",
        args.manifest_key,
        args.as_of,
        args.bronze_run_id,
    )
    manifest = json.loads(store.get(keys[0]))
    ingested = datetime.fromisoformat(manifest["ingested_at"])
    snapshots, references = {}, {}
    for name in ("province", "destination"):
        table = f"travel.gold_v2.{name}"
        if not spark.catalog.tableExists(table):
            raise ValueError(f"Missing {table}; materialize geography first")
        spark.catalog.refreshTable(table)
        snapshots[table] = current_snapshot(spark, table)
        references[name] = spark.read.option("snapshot-id", snapshots[table]).table(
            table
        )
    provinces = {
        r.province_id
        for r in references["province"].where("valid_to IS NULL").collect()
    }
    destinations = {
        r.destination_id: r.province_id for r in references["destination"].collect()
    }
    tables, quality = blog.normalize_blog(
        records,
        provinces,
        destinations,
        chunk_size=args.chunk_size,
        chunk_overlap=args.chunk_overlap,
    )
    files = (
        Path(__file__),
        DDL,
        Path(blog.__file__),
        Path(raw_blog.__file__),
        ROOT / "src/travel_intelligence/silver/normalization.py",
        ROOT / "src/travel_intelligence/silver/places.py",
        ROOT / "src/travel_intelligence/ingestion/bronze_selection.py",
        Path(write_table.__code__.co_filename),
        Path(table_write_lock.__wrapped__.__code__.co_filename),
    )
    hashes = {
        p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in files
    }
    inputs = {
        "bronze_pins": [asdict(pin) for pin in pins],
        "geography_snapshots": snapshots,
        "logic": hashes,
        "chunk_size": args.chunk_size,
        "chunk_overlap": args.chunk_overlap,
        "geography_role": "source_search_target",
    }
    writes = {}
    with table_write_lock(spark, GROUP_LOCK):
        if args.execute_writes:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS travel.silver_v2")
        for name in [args.table] if args.table else blog.TABLES:
            target = f"travel.silver_v2.{name}"
            table_inputs = dict(inputs)
            if name == "blog_article_destinations":
                if not spark.catalog.tableExists(PARENT):
                    raise ValueError(
                        "Materialize blog_articles_chunk from the same "
                        "Bronze/settings first"
                    )
                spark.catalog.refreshTable(PARENT)
                _, schema = table_definition(spark, "blog_articles_chunk", DDL)
                expected = spark.createDataFrame(tables["blog_articles_chunk"], schema)
                if different(spark.table(PARENT).select(schema.names), expected):
                    raise ValueError(
                        "Parent blog chunks differ; materialize chunks "
                        "with the same Bronze/settings first"
                    )
                table_inputs["parent_snapshot"] = {
                    PARENT: current_snapshot(spark, PARENT)
                }
            if spark.catalog.tableExists(target):
                spark.catalog.refreshTable(target)
                sid = current_snapshot(spark, target)
                prior = (
                    spark.sql(
                        f"SELECT summary FROM {target}.snapshots "
                        f"WHERE snapshot_id={sid}"
                    )
                    .first()
                    .summary
                )
                if (
                    prior.get("blog.source-ingested-at")
                    and datetime.fromisoformat(prior["blog.source-ingested-at"])
                    > ingested
                ):
                    raise ValueError(
                        "Refusing to replace a newer blog snapshot with older Bronze"
                    )
            if pin_bronze_objects(store, keys) != pins:
                raise ValueError("Blog Bronze changed before commit; retry")
            if any(
                current_snapshot(spark, table) != sid
                for table, sid in snapshots.items()
            ):
                raise ValueError("Blog geography changed before commit; retry")
            if any(
                hashlib.sha256(p.read_bytes()).hexdigest()
                != hashes[p.relative_to(ROOT).as_posix()]
                for p in files
            ):
                raise ValueError("Blog normalization code changed before commit; retry")
            version = (
                "sha256:"
                + hashlib.sha256(
                    json.dumps(table_inputs, sort_keys=True).encode()
                ).hexdigest()
            )
            write = write_table(
                spark,
                name,
                tables[name],
                args.execute_writes,
                ddl_path=DDL,
                snapshot_properties={
                    "silver.input-version": version,
                    "silver.input-pins": json.dumps(table_inputs, sort_keys=True),
                    "silver.as-of": args.as_of.isoformat(),
                    "blog.source-ingested-at": ingested.isoformat(),
                },
            )
            if write["status"] == "skipped":
                committed = (
                    spark.sql(
                        f"SELECT summary FROM {target}.snapshots "
                        f"WHERE snapshot_id={write['snapshot_id']}"
                    )
                    .first()
                    .summary
                )
                version = committed["silver.input-version"]
                table_inputs = json.loads(committed["silver.input-pins"])
                print("Thành công, không có dữ liệu mới được cập nhật", flush=True)
            writes[name] = {
                **write,
                "input_version": version,
                "input_pins": table_inputs,
            }
    return {
        "writes": writes,
        "quality": quality,
        "manifest_key": keys[0],
        "bronze_run_id": selected.run_id,
        "as_of": args.as_of.isoformat(),
        "row_counts": {name: len(tables[name]) for name in writes},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-key", action="append", default=[])
    parser.add_argument("--bronze-run-id")
    parser.add_argument("--table", choices=blog.TABLES)
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--chunk-size", type=int, default=blog.CHUNK_SIZE)
    parser.add_argument("--chunk-overlap", type=int, default=blog.CHUNK_OVERLAP)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    args.as_of = args.as_of or datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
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
