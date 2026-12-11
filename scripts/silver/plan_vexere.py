"""Validate and materialize reviewed Vexere offers from paired Bronze manifests."""

import argparse
import hashlib
import json
import os
import re
from collections import Counter
from dataclasses import asdict
from datetime import datetime
from pathlib import Path

from minio import Minio

from scripts.ingestion import review_vexere_routes
from scripts.silver import vexere_mapping
from scripts.silver.commit_weather import ROOT, VIETNAM, bronze_manifest_keys, write_verified
from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.ingestion.bronze_read import BronzeSnapshotReader, pin_bronze_objects
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.silver.weather import digest

TABLE = "vexere_offer_reviewed"
TARGET = f"travel.silver_v2.{TABLE}"
DDL = ROOT / "infra/spark/sql/silver_v2_vexere.sql"
PREFIX = "bronze/_manifests/vexere/"


def paired_inputs(client, bucket, store, requested, as_of):
    if len(requested) > 2 or len(set(requested)) != len(requested) or any(
        not key.startswith(PREFIX) or not key.endswith(".json") for key in requested
    ):
        raise ValueError("Expected distinct Vexere decision and offer manifest keys")
    keys_by_type = {}
    for key in requested:
        data = store.get(key)
        kind = json.loads(data).get("record_type") if data else None
        if kind not in {"transport_offer", "route_decision"} or kind in keys_by_type:
            raise ValueError("Expected one Vexere manifest per record type")
        keys_by_type[kind] = key
    decision_key = keys_by_type.get("route_decision")
    if not decision_key:
        decision_key, = bronze_manifest_keys(
            store, client.list_objects(bucket, prefix=PREFIX, recursive=True),
            "vexere", ("route_decision",), as_of, "latest",
        )

    reader = BronzeSnapshotReader(store, allowed_sources=("vexere",))
    decision_pins = pin_bronze_objects(store, [decision_key])
    decision_rows = list(reader.records(decision_pins))
    if not decision_rows or any(row["record_type"] != "route_decision" for row in decision_rows):
        raise ValueError("Expected nonempty route decisions in Bronze")
    decisions = [json.loads(row["payload_json"]) for row in decision_rows]
    offer_keys = {decision.get("source_offer_manifest_key") for decision in decisions}
    if len(offer_keys) != 1:
        raise ValueError("Vexere decisions must reference exactly one source offer manifest")
    offer_key, = offer_keys
    if not isinstance(offer_key, str) or not re.fullmatch(
        re.escape(PREFIX) + r"b_vexere_[0-9a-f]{64}\.json", offer_key,
    ):
        raise ValueError("Vexere decisions are missing a valid source offer manifest")
    if keys_by_type.get("transport_offer", offer_key) != offer_key:
        raise ValueError("Explicit Vexere offer and decision manifests do not match")
    offer_pins = pin_bronze_objects(store, [offer_key])
    offers = list(reader.records(offer_pins))
    if not offers or any(row["record_type"] != "transport_offer" for row in offers):
        raise ValueError("Expected nonempty transport offers in Bronze")
    return reader, (*offer_pins, *decision_pins), offers, decisions, offer_key


def main():
    from pyspark.sql.types import StructType

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-key", action="append", default=[])
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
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
    reader, pins, offers, decisions, offer_key = paired_inputs(
        client, bucket, store, args.manifest_key, as_of,
    )
    sources = (
        Path(__file__).resolve(), DDL, Path(vexere_mapping.__file__),
        Path(review_vexere_routes.__file__), Path(write_verified.__code__.co_filename),
    )

    def code_hashes():
        return {
            path.relative_to(ROOT).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sources
        }

    hashes = code_hashes()
    build_id = digest({
        "contract_version": "vexere-offer-reviewed-silver-v1",
        "bronze_pins": [asdict(pin) for pin in pins],
        "sources": hashes,
    })
    if args.expected_build_id is not None and args.expected_build_id != build_id:
        raise ValueError("Silver build ID differs from expected build")
    rows = vexere_mapping.apply_screening(offers, decisions, build_id, offer_key)
    if len({row["offer_sk"] for row in rows}) != len(rows):
        raise ValueError("Duplicate reviewed Vexere offer keys")

    ddl = DDL.read_text(encoding="utf-8")
    match = re.search(rf"{TABLE}\s*\((.*?)\)\s*USING", ddl, re.S)
    if not match:
        raise ValueError("Unexpected reviewed Vexere DDL")
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(match[1])
        schema = StructType.fromJson(json.loads(parsed.json()))
        if any(row.keys() != set(schema.fieldNames()) for row in rows):
            raise ValueError("Vexere projection differs from DDL")
        partitions = max(1, (len(rows) + 1999) // 2000)
        frame = spark.createDataFrame(
            spark.sparkContext.parallelize(rows, partitions), schema,
        ).cache()
        count = frame.count()
        if count != len(offers):
            raise ValueError("Vexere Bronze/Silver row count mismatch")
        result = {"status": "plan_only", "snapshot_id": None}
        if args.execute_writes:
            if code_hashes() != hashes:
                raise ValueError("Vexere code or DDL changed before write")
            reader.verify(pins)
            result = write_verified(spark, frame, ddl, build_id, count, target=TARGET)
        print(json.dumps({
            "target": TARGET, "silver_build_id": build_id, "write_result": result,
            "row_counts": {TABLE: count},
            "manifest_keys": [pin.manifest_key for pin in pins],
            "bronze_pins": [asdict(pin) for pin in pins],
            "route_statuses": dict(Counter(row["route_screening_status"] for row in rows)),
            "eligible_gold_rows": sum(
                row["route_screening_status"] == "accepted" and not row["quality_codes"]
                for row in rows
            ),
        }), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
