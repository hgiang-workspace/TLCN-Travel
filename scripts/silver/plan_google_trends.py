"""Plan or explicitly append Google Trends Silver from pinned Bronze."""

import argparse
import hashlib
import json
import os
import re
from dataclasses import asdict
from datetime import date, datetime, timezone
from pathlib import Path

from minio import Minio
from pyspark.sql.types import StructType

from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.ingestion.bronze_read import (
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.ingestion.tripadvisor import canonical_json


def digest(value):
    return "sha256:" + hashlib.sha256(
        canonical_json(value).encode("utf-8")
    ).hexdigest()


def write_verified(spark, frame, ddl, build_id):
    """Append a new build, or verify a sequential rerun without appending."""
    target = "travel.silver_v2.google_trends_monthly"
    columns = frame.columns
    expected_count = frame.count()

    def same(left, right):
        return (
            left.count() == expected_count
            and not left.exceptAll(right).limit(1).count()
            and not right.exceptAll(left).limit(1).count()
        )

    def signature(schema):
        return [
            (field.name, field.dataType.simpleString(), field.nullable)
            for field in schema
        ]

    if spark.catalog.tableExists(target):
        if signature(spark.table(target).schema) != signature(frame.schema):
            raise ValueError("Existing Silver schema differs; refusing write")

    spark.sql(ddl)
    existing = spark.table(target)
    existing = existing.where(
        existing["silver_build_id"] == build_id
    ).select(*columns)

    if existing.limit(1).count():
        if not same(existing, frame):
            raise ValueError("Existing build differs; refusing write")
        status = "already_present"
    else:
        frame.writeTo(target).append()
        status = "written"

    spark.catalog.refreshTable(target)
    refs = spark.sql(
        f"SELECT snapshot_id FROM {target}.refs WHERE name = 'main'"
    ).collect()
    if len(refs) != 1:
        raise ValueError("Cannot resolve committed snapshot; inspect before retry")
    snapshot_id = int(refs[0]["snapshot_id"])
    committed = spark.read.option("snapshot-id", str(snapshot_id)).table(target)
    committed = committed.where(
        committed["silver_build_id"] == build_id
    ).select(*columns)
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
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
    args = parser.parse_args()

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
        allowed_sources=("google_trends",),
    )
    reader.verify(pins)
    records = list(reader.records(pins))

    if not records:
        raise ValueError("Bronze batch is empty")

    root = Path(__file__).resolve().parents[2]
    ddl_path = root / "infra/spark/sql/silver_v2_google_trends.sql"
    ddl = ddl_path.read_text(encoding="utf-8")

    build_inputs = {
        "bronze_pins": [asdict(pin) for pin in pins],
        "mapper_sha256": hashlib.sha256(
            Path(__file__).read_bytes()
        ).hexdigest(),
        "ddl_sha256": hashlib.sha256(
            ddl_path.read_bytes()
        ).hexdigest(),
        "contract_version": "google-trends-silver-v1",
    }
    build_id = digest(build_inputs)
    if args.execute_writes and args.expected_build_id != build_id:
        raise ValueError("WRITE requires expected build ID from current PLAN")

    mapped = []
    bronze_keys = set()
    series_keys = set()

    for record in records:
        if record["record_type"] != "monthly_interest_csv_v1":
            raise ValueError("Unexpected Bronze record type")

        bronze_key = (
            record["batch_id"],
            record["source_row_index"],
        )
        if bronze_key in bronze_keys:
            raise ValueError("Duplicate Bronze record key")
        bronze_keys.add(bronze_key)

        payload = json.loads(record["payload_json"])
        raw = payload["source_csv_row"]
        query = payload["query"]

        query_hash = hashlib.sha256(
            canonical_json(query).encode("utf-8")
        ).hexdigest()

        if query_hash != payload["query_sha256"]:
            raise ValueError("Query hash mismatch")
        if payload["normalization_group"] != query_hash:
            raise ValueError("Normalization group mismatch")
        if payload["normalization_scope"] != (
            "single_keyword_full_requested_window"
        ):
            raise ValueError("Unexpected normalization scope")

        for field in (
            "geo_id", "geo_name", "keyword", "search_geo",
            "category", "timezone_minutes",
        ):
            if raw[field] != str(query[field]):
                raise ValueError(f"Query/CSV mismatch: {field}")

        period = date.fromisoformat(raw["date"])
        request_start = date.fromisoformat(query["start"])
        request_end = date.fromisoformat(query["end"])

        if period.day != 1:
            raise ValueError("Expected monthly period start")
        if not request_start <= period <= request_end:
            raise ValueError("Period outside requested window")

        collected = datetime.fromisoformat(
            raw["collected_at"].replace("Z", "+00:00")
        )
        if collected.utcoffset() is None:
            raise ValueError("Collection timestamp needs timezone")

        collected_utc = collected.astimezone(timezone.utc)
        if period > collected_utc.date():
            raise ValueError("Period starts after collection")

        timestamp_day = datetime.fromtimestamp(
            int(raw["timestamp"]), timezone.utc
        ).date()
        if timestamp_day != period:
            raise ValueError("Timestamp/date mismatch")

        if not raw["interest"].isdigit():
            raise ValueError("Invalid interest score")
        interest = int(raw["interest"])
        if not 0 <= interest <= 100:
            raise ValueError("Interest outside 0-100")

        period_open = (
            period.year, period.month
        ) == (
            collected_utc.year, collected_utc.month
        )
        if payload["period_open_at_collection"] != period_open:
            raise ValueError("Open-period flag mismatch")

        partial = payload.get("source_is_partial")
        if partial is not None and type(partial) is not bool:
            raise ValueError("Invalid source partial flag")

        series_key = (
            query_hash,
            raw["collected_at"],
            raw["date"],
        )
        if series_key in series_keys:
            raise ValueError("Duplicate series/month observation")
        series_keys.add(series_key)

        source_key = digest([
            record["source_id"],
            record["batch_id"],
            record["source_row_index"],
        ])

        mapped.append({
            "observation_sk": digest([
                "google_trends_observation", source_key,
            ]),
            "silver_build_id": build_id,
            "source_record_sk": source_key,
            "bronze_batch_id": record["batch_id"],
            "bronze_manifest_key": record["manifest_key"],
            "source_row_index": record["source_row_index"],
            "source_payload_hash": record["payload_hash"],
            "geo_id": raw["geo_id"],
            "geo_name": raw["geo_name"],
            "keyword": raw["keyword"],
            "search_geo": raw["search_geo"],
            "category": int(raw["category"]),
            "search_property": query["property"],
            "timezone_minutes": int(raw["timezone_minutes"]),
            "period_start": period,
            "interest_score": interest,
            "collected_at_utc": collected_utc.replace(tzinfo=None),
            "collected_at_raw": raw["collected_at"],
            "request_start": request_start,
            "request_end": request_end,
            "normalization_group": payload["normalization_group"],
            "normalization_scope": payload["normalization_scope"],
            "query_sha256": query_hash,
            "period_open_at_collection": period_open,
            "source_is_partial": partial,
            "quality_codes": payload["quality_codes"],
        })

    reader.verify(pins)

    match = re.search(
        r"google_trends_monthly\s*\((.*?)\)\s*USING",
        ddl,
        re.S,
    )
    if not match:
        raise ValueError("Unexpected Silver DDL")

    spark = build_spark()
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")

        parsed = (
            spark._jsparkSession.sessionState()
            .sqlParser()
            .parseTableSchema(match.group(1))
        )
        schema = StructType.fromJson(json.loads(parsed.json()))

        if set(mapped[0]) != set(schema.fieldNames()):
            raise ValueError("Mapped fields differ from DDL")

        frame = spark.createDataFrame(mapped, schema).cache()
        spark_count = frame.count()
        unique_keys = len({row["observation_sk"] for row in mapped})

        if spark_count != len(records) or unique_keys != len(records):
            raise ValueError("Silver count/key reconciliation failed")

        write_result = {
            "status": "plan_only",
            "snapshot_id": None,
            "spark_snapshot_verified": False,
        }
        if args.execute_writes:
            reader.verify(pins)
            write_result = write_verified(spark, frame, ddl, build_id)

        print(json.dumps({
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "writes_authorized": args.execute_writes,
            "write_result": write_result,
            "target": "travel.silver_v2.google_trends_monthly",
            "silver_build_id": build_id,
            "bronze_pins": [asdict(pin) for pin in pins],
            "build_inputs": build_inputs,
            "bronze_rows": len(records),
            "mapped_rows": len(mapped),
            "unique_keys": unique_keys,
            "series_count": len({
                row["normalization_group"] for row in mapped
            }),
            "open_period_rows": sum(
                row["period_open_at_collection"] for row in mapped
            ),
            "closed_period_rows": sum(
                not row["period_open_at_collection"] for row in mapped
            ),
            "unknown_source_partial_rows": sum(
                row["source_is_partial"] is None for row in mapped
            ),
            "spark_schema_verified": True,
            "spark_row_count": spark_count,
            "iceberg_write_verified": write_result["spark_snapshot_verified"],
            "trino_verified": False,
        }, ensure_ascii=True, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
