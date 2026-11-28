"""Read-only Foody price/rating preflight."""

import argparse
import hashlib
import json
import math
import os
import re
from collections import Counter
from dataclasses import asdict
from pathlib import Path

from minio import Minio
from pyspark.sql.types import StructType

from scripts.silver.foody_mapping import SOURCE_POLICY, map_record
from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.ingestion.bronze_read import (
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore


def number(value):
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(value)
    )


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
    store = MinioObjectStore(client, os.environ.get("S3_BUCKET", "travel-lakehouse"))
    pins = pin_bronze_objects(store, [args.manifest_key])
    reader = BronzeSnapshotReader(store, allowed_sources=("foody",))
    reader.verify(pins)
    records = list(reader.records(pins))
    if not records:
        raise ValueError("Bronze batch is empty")
    if any(row.get("record_type") != "restaurant" for row in records):
        raise ValueError("Expected Foody restaurant records")
    root = Path(__file__).resolve().parents[2]
    ddl_path = root / "infra/spark/sql/silver_v2_foody.sql"
    ddl = ddl_path.read_text(encoding="utf-8")
    build_inputs = {
        "bronze_pins": [asdict(pin) for pin in pins],
        "mapping_sha256": hashlib.sha256(
            Path(__file__).with_name("foody_mapping.py").read_bytes()
        ).hexdigest(),
        "ddl_sha256": hashlib.sha256(ddl_path.read_bytes()).hexdigest(),
        "contract_version": "foody-silver-v2-v1",
    }
    build_id = (
        "sha256:"
        + hashlib.sha256(
            json.dumps(build_inputs, sort_keys=True, separators=(",", ":")).encode(
                "utf-8"
            )
        ).hexdigest()
    )
    mapped = [map_record(row, build_id) for row in records]
    if args.execute_writes and args.expected_build_id != build_id:
        raise ValueError("WRITE requires --expected-build-id matching PLAN")
    keys = [row["observation_sk"] for row in mapped]
    if len(keys) != len(set(keys)):
        raise ValueError("Duplicate observation keys")
    match = re.search(r"foody_place_observation\s*\((.*?)\)\s*USING", ddl, re.S)
    if not match:
        raise ValueError("Unexpected Foody DDL")
    spark = build_spark()
    write_result = {"status": "plan_only", "snapshot_id": None}
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        parsed = (
            spark._jsparkSession.sessionState()
            .sqlParser()
            .parseTableSchema(match.group(1))
        )
        schema = StructType.fromJson(json.loads(parsed.json()))
        if any(set(row) != set(schema.fieldNames()) for row in mapped):
            raise ValueError("Mapping columns differ from DDL")
        frame = spark.createDataFrame(mapped, schema=schema, verifySchema=True)
        spark_rows = frame.count()
        if spark_rows != len(records):
            raise ValueError("Spark row count mismatch")
        target = "travel.silver_v2.foody_place_observation"

        def signature(value):
            return {f.name: (f.dataType.simpleString(), f.nullable) for f in value}

        if spark.catalog.tableExists(target):
            if signature(spark.table(target).schema) != signature(schema):
                raise ValueError("Existing target schema differs from DDL")
        if args.execute_writes:
            reader.verify(pins)
            spark.sql(ddl)
            columns = schema.fieldNames()
            frame = frame.select(*columns)
            existing = (
                spark.table(target)
                .where(f"silver_build_id = '{build_id}'")
                .select(*columns)
            )

            def same(left, right):
                return (
                    left.count() == spark_rows
                    and not left.exceptAll(right).limit(1).count()
                    and not right.exceptAll(left).limit(1).count()
                )

            if existing.count():
                if not same(existing, frame):
                    raise ValueError("Existing build differs; refusing write")
                write_result["status"] = "already_present"
            else:
                frame.writeTo(target).append()
                write_result["status"] = "written"
            spark.catalog.refreshTable(target)
            refs = spark.sql(
                f"SELECT snapshot_id FROM {target}.refs WHERE name = 'main'"
            ).collect()
            if len(refs) != 1:
                raise ValueError("Cannot resolve snapshot; inspect before retry")
            snapshot_id = int(refs[0]["snapshot_id"])
            committed = (
                spark.read.option("snapshot-id", str(snapshot_id))
                .table(target)
                .where(f"silver_build_id = '{build_id}'")
                .select(*columns)
            )
            if not same(committed, frame):
                raise ValueError("Snapshot verification failed; inspect before retry")
            write_result.update(snapshot_id=snapshot_id, spark_snapshot_verified=True)
    finally:
        spark.stop()

    issues = Counter()
    candidates = []
    urls = []

    for record in records:
        payload = json.loads(record["payload_json"])
        rating = payload.get("rating_avg")
        low = payload.get("price_min")
        high = payload.get("price_max")
        url = payload.get("source_url")

        reasons = []
        if not number(rating):
            reasons.append("MISSING_OR_INVALID_RATING")
        if not number(low) or not number(high):
            reasons.append("MISSING_OR_INVALID_PRICE")
        elif low < 0 or high < low:
            reasons.append("INVALID_PRICE_RANGE")
        if not isinstance(url, str) or not url.strip():
            reasons.append("MISSING_SOURCE_URL")
        else:
            urls.append(url.strip())

        issues.update(reasons)
        if not reasons:
            candidates.append(payload)

    reader.verify(pins)
    duplicate_urls = {url: count for url, count in Counter(urls).items() if count > 1}

    print(
        json.dumps(
            {
                "mode": "WRITE" if args.execute_writes else "PLAN",
                "writes_authorized": args.execute_writes,
                "write_result": write_result,
                "trino_verified": False,
                "target": "travel.silver_v2.foody_place_observation",
                "bronze_pins": [asdict(pin) for pin in pins],
                "source_rows": len(records),
                "silver_build_id": build_id,
                "build_inputs": build_inputs,
                "mapped_rows": len(mapped),
                "unique_observation_keys": len(set(keys)),
                "spark_schema_verified": True,
                "spark_row_count": spark_rows,
                "candidate_rows": len(candidates),
                "excluded_rows": len(records) - len(candidates),
                "issue_counts": dict(issues),
                "duplicate_source_url_groups": len(duplicate_urls),
                "cities": dict(
                    Counter(
                        row.get("province") or row.get("city") or "UNKNOWN"
                        for row in candidates
                    )
                ),
                "currency_verified": all(r["price_unit_verified"] for r in mapped),
                "rating_scale_verified": all(
                    r["rating_scale_verified"] for r in mapped
                ),
                "source_policy": SOURCE_POLICY,
                "ready_for_publication": False,
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
