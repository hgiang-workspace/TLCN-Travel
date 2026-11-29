"""Load Vexere route screening decisions from Bronze."""

import argparse
import hashlib
import json
import os
import re
from dataclasses import asdict
from datetime import datetime
from pathlib import Path

from minio import Minio

from scripts.silver.commit_weather import ROOT, VIETNAM, bronze_manifest_keys, write_verified
from travel_intelligence.ingestion.adapters import payload_hash
from travel_intelligence.ingestion.bronze_read import BronzeSnapshotReader, pin_bronze_objects
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.silver.normalization import _id
from travel_intelligence.silver.weather import digest

TABLE = "vexere_offer"
TARGET = f"travel.silver_v2.{TABLE}"
DDL = ROOT / "infra/spark/sql/silver_vexere_offer.sql"


def map_rows(records, build_id):
    rows = []
    for record in records:
        if record["record_type"] != "route_decision":
            raise ValueError("Expected Vexere route decisions")
        decision = json.loads(record["payload_json"])
        if payload_hash(decision) != record["payload_hash"]:
            raise ValueError("Vexere route decision payload hash mismatch")

        rows.append({
            "observation_sk": _id(
                "vexere-route-decision", build_id, decision["source_row_index"]
            ),
            "source_row_index": decision["source_row_index"],
            "record_sha256": decision["record_sha256"],
            "status": decision["status"],
            "review_method": decision["review_method"],
            "basis": decision["basis"],
            "pickup_raw": decision.get("pickup_raw"),
            "dropoff_raw": decision.get("dropoff_raw"),
            "screening_note": decision.get("screening_note"),
            "crosswalk_sha256": decision.get("crosswalk_sha256"),
            "crosswalk_geography_version": decision.get("crosswalk_geography_version"),
            "crosswalk_mapping_ids": decision.get("crosswalk_mapping_ids"),
            "crosswalk_evidence": decision.get("crosswalk_evidence"),
            "silver_build_id": build_id,
            "bronze_batch_id": record["batch_id"],
            "bronze_manifest_key": record["manifest_key"],
            "bronze_parquet_sha256": record["bronze_object_sha256"],
        })
    return rows


def main():
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType

    from scripts.smoke.spark_iceberg_smoke import build_spark

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-key", action="append", default=[])
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--expected-build-id")
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    as_of = args.as_of or datetime.now(VIETNAM)
    if as_of.utcoffset() is None:
        parser.error("--as-of must include a UTC offset")
    client = Minio(
        os.environ.get("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    bucket = os.environ.get("BRONZE_BUCKET") or os.environ.get("S3_BUCKET", "travel-lakehouse")
    store = MinioObjectStore(client, bucket)
    prefix = "bronze/_manifests/vexere/"
    keys = args.manifest_key or bronze_manifest_keys(
        store, client.list_objects(bucket, prefix=prefix, recursive=True),
        "vexere", ("route_decision",), as_of, "latest",
    )
    if len(keys) != 1 or not keys[0].startswith(prefix) or not keys[0].endswith(".json"):
        parser.error("Expected one Vexere route decision manifest key")
    pins = pin_bronze_objects(store, keys)
    reader = BronzeSnapshotReader(store, allowed_sources=("vexere",))
    records = list(reader.records(pins))
    if not records:
        raise ValueError("Empty Bronze route decision batch")
    ddl_bytes = DDL.read_bytes()
    loader = Path(__file__)
    loader_hash = hashlib.sha256(loader.read_bytes()).hexdigest()
    ddl = ddl_bytes.decode("utf-8")
    columns = re.search(r"vexere_offer\s*\((.*?)\)\s*USING", ddl, re.S)
    if columns is None:
        raise ValueError("Unexpected Vexere offer DDL")
    build_id = digest({
        "contract_version": "vexere-route-decision-silver-v1",
        "bronze_pins": [asdict(pin) for pin in pins],
        "loader_sha256": loader_hash,
        "ddl_sha256": hashlib.sha256(ddl_bytes).hexdigest(),
    })

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(columns[1])
        schema = StructType.fromJson(json.loads(parsed.json()))
        if spark.catalog.tableExists(TARGET):
            # A catalog rename preserves both the data and the original build.
            existing = (
                spark.table(TARGET)
                .where(F.col("bronze_manifest_key") == keys[0])
                .groupBy("silver_build_id")
                .agg(F.collect_set("bronze_parquet_sha256").alias("hashes"))
                .take(2)
            )
            if existing:
                incoming_hashes = {row["bronze_object_sha256"] for row in records}
                if len(existing) != 1 or set(existing[0]["hashes"]) != incoming_hashes:
                    raise ValueError("Conflicting committed Vexere Bronze lineage")
                build_id = existing[0]["silver_build_id"]
        if args.expected_build_id is not None and args.expected_build_id != build_id:
            raise ValueError("Silver build ID differs from expected build")

        rows = map_rows(records, build_id)
        if len({row["observation_sk"] for row in rows}) != len(rows):
            raise ValueError("Duplicate Vexere route decision keys")
        partitions = max(1, min(64, (len(rows) + 1999) // 2000))
        frame = spark.createDataFrame(
            spark.sparkContext.parallelize(rows, partitions), schema,
        ).cache()
        count = frame.count()
        if count != len(rows):
            raise ValueError("Vexere Silver row count mismatch")
        result = {"status": "plan_only", "snapshot_id": None}
        if args.execute_writes:
            if DDL.read_bytes() != ddl_bytes or hashlib.sha256(loader.read_bytes()).hexdigest() != loader_hash:
                raise ValueError("Vexere code or DDL changed before write")
            reader.verify(pins)
            result = write_verified(spark, frame, ddl, build_id, count, target=TARGET)
        print(json.dumps({
            "target": TARGET, "silver_build_id": build_id, "write_result": result,
            "row_counts": {TABLE: count}, "manifest_keys": keys,
        }), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
