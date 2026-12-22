"""Publish a complete NER export or rebuild the registry from Iceberg."""

import argparse
import hashlib
import json
import os
import pickle
import sys
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryFile
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

from scripts.silver.load_blog import GROUP_LOCK, PARENT, build_spark, table_write_lock  # noqa: E402
from scripts.silver.load_places import write_table  # noqa: E402
from travel_intelligence.silver import blog_ner as ner  # noqa: E402

DDL = ROOT / "infra/spark/sql/silver_blog_ner.sql"
SILVER = "travel.silver_v2."
MIA = SILVER + "mia_articles_chunk"
EMPTY = "blog.empty-annotations"


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def snapshot(spark, table):
    if not spark.catalog.tableExists(table):
        return None
    spark.catalog.refreshTable(table)
    ref = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()
    return ref.snapshot_id if ref else None


class MentionRows:
    """Replay validated batches for schema checking and Spark parallelize."""

    def __init__(self, stream):
        self.stream = stream
        self.count = 0

    def add(self, batch):
        pickle.dump(batch, self.stream, protocol=pickle.HIGHEST_PROTOCOL)
        self.count += len(batch)

    def __len__(self):
        return self.count

    def __iter__(self):
        self.stream.seek(0)
        remaining = self.count
        while remaining:
            batch = pickle.load(self.stream)
            yield from batch
            remaining -= len(batch)


def input_pins(spark, parent, args):
    files = (
        Path(__file__),
        DDL,
        Path(ner.__file__),
        ROOT / "src/travel_intelligence/silver/normalization.py",
        Path(write_table.__code__.co_filename),
        Path(table_write_lock.__wrapped__.__code__.co_filename),
    )
    pins = {
        "logic": {
            p.relative_to(ROOT).as_posix(): digest(p.read_bytes()) for p in files
        },
        "snapshots": {parent: snapshot(spark, parent)},
    }
    if args.input:
        pins["snapshots"][MIA] = snapshot(spark, MIA)
        for key, path in (("jsonl", args.input), ("mia_jsonl", args.mia_input)):
            with path.open("rb") as stream:
                pins[key] = (
                    "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
                )
    return pins


def load(spark, args):
    name = args.table
    target = SILVER + name
    parent = PARENT if name == ner.MENTIONS else SILVER + ner.MENTIONS
    with table_write_lock(spark, GROUP_LOCK), TemporaryFile() as spool:
        pins = input_pins(spark, parent, args)
        sid = pins["snapshots"][parent]
        if sid is None:
            raise ValueError(f"Materialize {parent} first")
        if args.input and pins["snapshots"][MIA] is None:
            raise ValueError(f"Materialize {MIA} first")
        source = spark.read.option("snapshot-id", sid).table(parent)
        prior = snapshot(spark, target)
        existing = (
            spark.read.option("snapshot-id", prior).table(target) if prior else None
        )
        properties = {}
        if name == ner.MENTIONS:
            chunks = {}
            for row in source.select("chunk_id", "section_title", "content").collect():
                if row.chunk_id in chunks:
                    raise ValueError(f"Duplicate parent chunk {row.chunk_id}")
                chunks[row.chunk_id] = row
            annotated = set()
            prior_empty = []
            if existing is not None:
                annotated = {
                    r.chunk_id
                    for r in existing.where("label_source='annotation'")
                    .select("chunk_id")
                    .distinct()
                    .collect()
                }
                summary = (
                    spark.sql(
                        f"SELECT summary FROM {target}.snapshots "
                        f"WHERE snapshot_id={prior}"
                    )
                    .first()
                    .summary
                )
                prior_empty = json.loads(summary[EMPTY])
                annotated.update(prior_empty)
            with args.input.open(encoding="utf-8-sig") as stream:
                blog_rows, empty = ner.validate(stream, chunks, annotated)
            rows = MentionRows(spool)
            rows.add(blog_rows)
            mia = spark.read.option("snapshot-id", pins["snapshots"][MIA]).table(MIA)
            signatures = {}
            for row in (
                mia.select("chunk_id", "article_id", "section_title", "content")
                .repartition(12)
                .toLocalIterator()
            ):
                if row.chunk_id in chunks or row.chunk_id in signatures:
                    raise ValueError(f"Ambiguous chunk_id {row.chunk_id}")
                signatures[row.chunk_id] = ner.mia_signature(row)
            with args.mia_input.open(encoding="utf-8-sig") as stream:
                for batch in ner.mia_batches(stream, signatures, annotated):
                    rows.add(batch)
            properties[EMPTY] = json.dumps(empty)
        else:
            previous = (
                [row.asDict() for row in existing.collect()]
                if existing is not None
                else []
            )
            rows = ner.registry(
                source.select("entity_text", "entity_type").toLocalIterator(), previous
            )
            # Only confirmed links are inputs from the previous registry.
            linked = sorted(
                (r["entity_id"], *(r[k] for k in ner.LINKS))
                for r in previous
                if any(r[k] is not None for k in ner.LINKS)
            )
            pins["confirmed_links"] = digest(json.dumps(linked).encode())

        if snapshot(spark, target) != prior or input_pins(spark, parent, args) != {
            k: v for k, v in pins.items() if k != "confirmed_links"
        }:
            raise ValueError("NER inputs or target changed before commit, retry")
        serialized = json.dumps(pins, sort_keys=True)
        version = digest(serialized.encode())
        properties.update(
            {
                "silver.input-version": version,
                "silver.input-pins": serialized,
                "silver.as-of": args.as_of.isoformat(),
            }
        )
        write = write_table(
            spark,
            name,
            rows,
            args.execute_writes,
            ddl_path=DDL,
            partitions=max(2, (len(rows) + 19999) // 20000),
            snapshot_properties=properties,
        )
        # Empty chunks can become annotated without changing any mention rows.
        if (
            name == ner.MENTIONS
            and write["status"] == "skipped"
            and (prior is None or empty != prior_empty)
        ):
            writer = spark.table(target).limit(0).writeTo(target)
            for key, value in properties.items():
                writer = writer.option(f"snapshot-property.{key}", value)
            writer.append()
            write.update(status="written", snapshot_id=snapshot(spark, target))
            if write["snapshot_id"] == prior:
                raise ValueError("Empty annotation metadata was not committed")
        if write["status"] == "skipped" and write["snapshot_id"] is not None:
            committed = (
                spark.sql(
                    f"SELECT summary FROM {target}.snapshots "
                    f"WHERE snapshot_id={write['snapshot_id']}"
                )
                .first()
                .summary
            )
            # Entity Linking can commit new links with its own snapshot metadata.
            if "silver.input-version" in committed and "silver.input-pins" in committed:
                version = committed["silver.input-version"]
                pins = json.loads(committed["silver.input-pins"])
            else:
                version = f"iceberg:{target}:{prior}"
                pins = {"snapshots": {target: prior}}
        return {
            **write,
            "input_version": version,
            "input_pins": pins,
            "row_counts": {name: len(rows)},
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", choices=(ner.MENTIONS, ner.REGISTRY), required=True)
    parser.add_argument("--input", type=Path)
    parser.add_argument("--mia-input", type=Path)
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    args.as_of = args.as_of or datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
    if args.as_of.utcoffset() is None:
        parser.error("as_of must include a timezone")
    if any(
        (args.table == ner.MENTIONS) != bool(path)
        for path in (args.input, args.mia_input)
    ):
        parser.error("Supply both --input and --mia-input only for blog_chunk_entities")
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
        print(json.dumps(load(spark, args), sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
