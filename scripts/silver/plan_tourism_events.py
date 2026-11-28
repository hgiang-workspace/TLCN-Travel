"""Plan or explicitly append tourism Events Silver from pinned Bronze."""

import argparse
import csv
import hashlib
import json
import os
import re
from collections import Counter
from dataclasses import asdict
from datetime import date, datetime, timezone
from pathlib import Path

from minio import Minio
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.ingestion.bronze_read import (
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.ingestion.tripadvisor import canonical_json

TARGET = "travel.silver_v2.tourism_event"
TRENDS_TABLE = "travel.gold_v2.fact_search_interest_monthly"
TRENDS_SNAPSHOT = 4461025884170917912
TRENDS_BUILD = (
    "sha256:760bcaeef72cd9a367eb2b719a5450b205e9f1a4e02ce1b500d0a9f83e7f7891"
)


def digest(value):
    return "sha256:" + hashlib.sha256(
        canonical_json(value).encode("utf-8")
    ).hexdigest()


def signature(schema):
    return [
        (field.name, field.dataType.simpleString(), field.nullable)
        for field in schema
    ]


def write_verified(spark, frame, ddl, build_id):
    expected_count = frame.count()

    def same(left, right):
        return (
            left.count() == expected_count
            and not left.exceptAll(right).limit(1).count()
            and not right.exceptAll(left).limit(1).count()
        )

    spark.sql(ddl)

    existing = (
        spark.table(TARGET)
        .where(F.col("silver_build_id") == build_id)
        .select(*frame.columns)
    )

    if existing.limit(1).count():
        if not same(existing, frame):
            raise ValueError("Existing build differs; refusing write")
        status = "already_present"
    else:
        frame.writeTo(TARGET).append()
        status = "written"

    spark.catalog.refreshTable(TARGET)
    refs = spark.sql(
        f"SELECT snapshot_id FROM {TARGET}.refs WHERE name = 'main'"
    ).collect()

    if len(refs) != 1:
        raise ValueError("Cannot resolve snapshot; inspect before retry")

    snapshot_id = int(refs[0]["snapshot_id"])
    committed = (
        spark.read.option("snapshot-id", str(snapshot_id))
        .table(TARGET)
        .where(F.col("silver_build_id") == build_id)
        .select(*frame.columns)
    )

    if not same(committed, frame):
        raise ValueError("Snapshot verification failed; inspect before retry")

    return {
        "status": status,
        "snapshot_id": snapshot_id,
        "spark_snapshot_verified": True,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-key", required=True)
    parser.add_argument("--expected-build-id")
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()

    root = Path(__file__).resolve().parents[2]
    mapping_path = root / "configs/geography/event_trends_mapping.csv"
    ddl_path = root / "infra/spark/sql/silver_v2_tourism_events.sql"

    mapping_bytes = mapping_path.read_bytes()
    ddl_bytes = ddl_path.read_bytes()
    ddl = ddl_bytes.decode("utf-8-sig")

    mapping_rows = list(csv.DictReader(
        mapping_bytes.decode("utf-8-sig").splitlines()
    ))
    mapping = {}

    for row in mapping_rows:
        label = row["source_label"].strip()
        if not label or label in mapping:
            raise ValueError("Missing or duplicate mapping source_label")

        mapping[label] = {
            "geo_id": row["geo_id"].strip() or None,
            "mapping_basis": row["mapping_basis"].strip(),
        }
        if not mapping[label]["mapping_basis"]:
            raise ValueError("Missing mapping_basis")

    client = Minio(
        os.environ.get("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    store = MinioObjectStore(
        client,
        os.environ.get("S3_BUCKET", "travel-lakehouse"),
    )
    pins = pin_bronze_objects(store, [args.manifest_key])
    reader = BronzeSnapshotReader(
        store,
        allowed_sources=("tourism_events",),
    )
    reader.verify(pins)
    records = list(reader.records(pins))

    if not records:
        raise ValueError("Bronze Events batch is empty")

    mapping_hash = hashlib.sha256(mapping_bytes).hexdigest()
    build_inputs = {
        "bronze_pins": [asdict(pin) for pin in pins],
        "mapping_sha256": mapping_hash,
        "ddl_sha256": hashlib.sha256(ddl_bytes).hexdigest(),
        "loader_sha256": hashlib.sha256(
            Path(__file__).read_bytes()
        ).hexdigest(),
        "trends_table": TRENDS_TABLE,
        "trends_snapshot_id": str(TRENDS_SNAPSHOT),
        "trends_build_id": TRENDS_BUILD,
        "contract_version": "tourism-events-silver-v1",
    }
    build_id = digest(build_inputs)

    if args.execute_writes and args.expected_build_id != build_id:
        raise ValueError("WRITE requires build ID from current PLAN")

    spark = build_spark()
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")

        geographies = (
            spark.read.option("snapshot-id", str(TRENDS_SNAPSHOT))
            .table(TRENDS_TABLE)
            .where(F.col("gold_build_id") == TRENDS_BUILD)
            .select("geo_id")
            .distinct()
            .collect()
        )
        known_ids = {row["geo_id"] for row in geographies}
        if not known_ids:
            raise ValueError("Pinned Trends reference is empty")

        unknown_ids = {
            row["geo_id"]
            for row in mapping.values()
            if row["geo_id"] and row["geo_id"] not in known_ids
        }
        if unknown_ids:
            raise ValueError(f"Mapping contains unknown geo IDs: {unknown_ids}")

        mapped = []
        bronze_keys = set()
        event_ids = set()

        for record in records:
            if record["record_type"] != "event_csv_v1":
                raise ValueError("Unexpected Events record type")

            bronze_key = (
                record["batch_id"], record["source_row_index"]
            )
            if bronze_key in bronze_keys:
                raise ValueError("Duplicate Bronze record key")
            bronze_keys.add(bronze_key)

            payload = json.loads(record["payload_json"])
            raw = payload["source_csv_row"]
            event_id = raw["event_id"].strip()

            if not event_id or event_id in event_ids:
                raise ValueError("Missing or duplicate event ID")
            event_ids.add(event_id)

            start = date.fromisoformat(raw["start_date"])
            end = date.fromisoformat(raw["end_date"])
            if end < start:
                raise ValueError(f"Invalid event date range: {event_id}")

            collected = datetime.fromisoformat(
                raw["crawl_time"].replace("Z", "+00:00")
            )
            if collected.utcoffset() is None:
                raise ValueError("Collection timestamp needs timezone")

            province = raw["province"].strip()
            match = mapping.get(province, {
                "geo_id": None,
                "mapping_basis": "source_label_not_found",
            })
            geo_id = match["geo_id"]
            status = "mapped" if geo_id else "unresolved"

            quality = [
                "DATE_PRECISION_UNVERIFIED",
                "SOURCE_REPORTED_EVENT",
            ]
            if not geo_id:
                quality.append("GEOGRAPHY_UNRESOLVED")

            source_key = digest([
                record["source_id"],
                record["batch_id"],
                record["source_row_index"],
            ])

            mapped.append({
                "event_sk": digest(["tourism_events", event_id]),
                "silver_build_id": build_id,
                "source_record_sk": source_key,
                "bronze_batch_id": record["batch_id"],
                "bronze_manifest_key": record["manifest_key"],
                "source_row_index": record["source_row_index"],
                "source_payload_hash": record["payload_hash"],
                "source_event_id": event_id,
                "event_name": raw["event_name"].strip(),
                "event_type_raw": raw.get("event_type") or None,
                "description": raw.get("description") or None,
                "province_raw": raw["province"],
                "location_raw": raw.get("location") or None,
                "geo_id": geo_id,
                "mapping_basis": match["mapping_basis"],
                "mapping_status": status,
                "mapping_sha256": mapping_hash,
                "start_date": start,
                "end_date": end,
                "date_precision": "unverified",
                "source": raw["source"],
                "source_url": raw["source_url"],
                "collected_at_utc": collected.astimezone(
                    timezone.utc
                ).replace(tzinfo=None),
                "collected_at_raw": raw["crawl_time"],
                "quality_codes": quality,
            })

        reader.verify(pins)

        match = re.search(
            r"tourism_event\s*\((.*?)\)\s*USING",
            ddl,
            re.S,
        )
        if not match:
            raise ValueError("Unexpected Events DDL")

        parsed = (
            spark._jsparkSession.sessionState()
            .sqlParser()
            .parseTableSchema(match.group(1))
        )
        schema = StructType.fromJson(json.loads(parsed.json()))

        if set(mapped[0]) != set(schema.fieldNames()):
            raise ValueError("Mapped fields differ from Events DDL")

        frame = spark.createDataFrame(mapped, schema).cache()
        count = frame.count()
        unique_keys = len({row["event_sk"] for row in mapped})

        if count != len(records) or unique_keys != count:
            raise ValueError("Events row/key reconciliation failed")

        if spark.catalog.tableExists(TARGET):
            if signature(spark.table(TARGET).schema) != signature(schema):
                raise ValueError("Existing Events schema differs; stopping")

        result = {
            "status": "plan_only",
            "snapshot_id": None,
            "spark_snapshot_verified": False,
        }

        if args.execute_writes:
            reader.verify(pins)
            result = write_verified(spark, frame, ddl, build_id)

        print(json.dumps({
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "target": TARGET,
            "silver_build_id": build_id,
            "build_inputs": build_inputs,
            "bronze_rows": len(records),
            "silver_rows": count,
            "unique_keys": unique_keys,
            "mapping_status_counts": dict(Counter(
                row["mapping_status"] for row in mapped
            )),
            "date_precision_counts": dict(Counter(
                row["date_precision"] for row in mapped
            )),
            "spark_schema_verified": True,
            "write_result": result,
            "trino_verified": False,
        }, ensure_ascii=True, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()