"""Read-only preflight for the Vexere Silver loader."""

import argparse
import hashlib
import importlib.util
import json
import os
import re
from collections import Counter
from dataclasses import asdict
from pathlib import Path

from minio import Minio
from pyspark.sql.types import (
    ArrayType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from scripts.silver.vexere_mapping import apply_screening, map_record
from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.ingestion.bronze_read import (
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-key", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
    parser.add_argument("--route-decisions", type=Path)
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
        allowed_sources=("vexere",),
    )
    reader.verify(pins)

    # Consume all records to run end-of-file consistency checks.
    records = list(reader.records(pins))
    if not records:
        raise ValueError("Bronze batch is empty")

    if any(row.get("record_type") != "transport_offer" for row in records):
        raise ValueError("Expected only transport_offer records")

    bronze_keys = [(row["batch_id"], row["source_row_index"]) for row in records]
    if len(bronze_keys) != len(set(bronze_keys)):
        raise ValueError("Duplicate Bronze record keys")

    root = Path(__file__).resolve().parents[2]
    mapping_path = Path(__file__).with_name("vexere_mapping.py")
    ddl_path = root / "infra/spark/sql/silver_v2_vexere.sql"

    build_inputs = {
        "bronze_pins": [asdict(pin) for pin in pins],
        "mapping_sha256": hashlib.sha256(mapping_path.read_bytes()).hexdigest(),
        "ddl_sha256": hashlib.sha256(ddl_path.read_bytes()).hexdigest(),
        "contract_version": "vexere-silver-v2-v1",
    }
    if args.route_decisions:
        decision_bytes = args.route_decisions.read_bytes()
        cleaner_path = root / "ingestion/transport/data/raw/transport/clean_vexere.py"
        build_inputs["route_decisions_sha256"] = hashlib.sha256(
            decision_bytes
        ).hexdigest()
        build_inputs["cleaner_sha256"] = hashlib.sha256(
            cleaner_path.read_bytes()
        ).hexdigest()
    build_id = (
        "sha256:"
        + hashlib.sha256(
            json.dumps(
                build_inputs,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()
    )

    mapped = [map_record(record, build_id) for record in records]
    if args.route_decisions:
        spec = importlib.util.spec_from_file_location("vexere_cleaner", cleaner_path)
        cleaner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cleaner)
        apply_screening(
            records, mapped, json.loads(decision_bytes), cleaner.clean_records
        )
    if args.execute_writes and args.expected_build_id != build_id:
        raise ValueError("WRITE requires --expected-build-id matching PLAN")

    offer_keys = [row["offer_sk"] for row in mapped]
    if len(offer_keys) != len(set(offer_keys)):
        raise ValueError("Duplicate Silver offer keys")

    if len(mapped) != len(records):
        raise ValueError("Bronze/Silver row count mismatch")

    required = {
        "offer_sk",
        "silver_build_id",
        "source_record_sk",
        "bronze_batch_id",
        "bronze_manifest_key",
        "source_row_index",
        "route_screening_status",
        "route_screening_method",
        "quality_codes",
    }
    special_types = {
        "source_row_index": LongType(),
        "departure_date": DateType(),
        "crawl_date": DateType(),
        "collected_at_utc": TimestampType(),
        "price_vnd": DecimalType(18, 2),
        "duration_min": IntegerType(),
        "quality_codes": ArrayType(StringType(), containsNull=False),
    }
    schema = StructType(
        [
            StructField(
                name, special_types.get(name, StringType()), name not in required
            )
            for name in mapped[0]
        ]
    )
    expected_columns = set(schema.fieldNames())
    if any(set(row) != expected_columns for row in mapped):
        raise ValueError("Inconsistent mapped columns")

    spark = build_spark()
    write_result = {"status": "plan_only", "snapshot_id": None}
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        frame = spark.createDataFrame(mapped, schema=schema, verifySchema=True)
        spark_rows = frame.count()
        if spark_rows != len(mapped):
            raise ValueError("Spark row count mismatch")
        ddl = ddl_path.read_text(encoding="utf-8")
        match = re.search(r"vexere_offer\s*\((.*?)\)\s*USING", ddl, re.S)
        if not match:
            raise ValueError("Unexpected target DDL")
        parsed = (
            spark._jsparkSession.sessionState()
            .sqlParser()
            .parseTableSchema(match.group(1))
        )
        ddl_schema = StructType.fromJson(json.loads(parsed.json()))

        def signature(value):
            return {f.name: (f.dataType.simpleString(), f.nullable) for f in value}

        if signature(schema) != signature(ddl_schema):
            raise ValueError("Mapping schema differs from approved DDL")
        target = "travel.silver_v2.vexere_offer"
        if spark.catalog.tableExists(target):
            if signature(spark.table(target).schema) != signature(ddl_schema):
                raise ValueError("Existing target schema differs from DDL")
        if args.execute_writes:
            reader.verify(pins)
            spark.sql(ddl)
            columns = ddl_schema.fieldNames()
            frame = frame.select(*columns)
            existing = (
                spark.table(target)
                .where(f"silver_build_id = '{build_id}'")
                .select(*columns)
            )
            existing_count = existing.count()
            if existing_count:
                if (
                    existing_count != spark_rows
                    or existing.exceptAll(frame).limit(1).count()
                    or frame.exceptAll(existing).limit(1).count()
                ):
                    raise ValueError("Existing build differs; no changes made")
                write_result["status"] = "already_present"
            else:
                frame.writeTo(target).append()
                write_result["status"] = "written"
            spark.catalog.refreshTable(target)
            snapshot = spark.sql(
                f"SELECT snapshot_id FROM {target}.refs WHERE name = 'main'"
            ).collect()
            if len(snapshot) != 1:
                raise ValueError("Cannot resolve committed snapshot")
            snapshot_id = int(snapshot[0]["snapshot_id"])
            committed = (
                spark.read.option("snapshot-id", str(snapshot_id))
                .table(target)
                .where(f"silver_build_id = '{build_id}'")
                .select(*columns)
            )
            if (
                committed.count() != spark_rows
                or committed.exceptAll(frame).limit(1).count()
                or frame.exceptAll(committed).limit(1).count()
            ):
                raise ValueError(
                    "Committed snapshot verification failed; inspect before retry"
                )
            write_result["snapshot_id"] = snapshot_id
            write_result["spark_snapshot_verified"] = True
    finally:
        spark.stop()

    # Recheck immutable inputs after mapping.
    reader.verify(pins)

    report = {
        "mode": "WRITE" if args.execute_writes else "PLAN",
        "writes_authorized": args.execute_writes,
        "write_result": write_result,
        "ddl_schema_verified": True,
        "trino_verified": False,
        "target": "travel.silver_v2.vexere_offer",
        "bronze_pins": [asdict(pin) for pin in pins],
        "row_count": len(records),
        "unique_record_keys": len(set(bronze_keys)),
        "record_types": dict(Counter(row["record_type"] for row in records)),
        "mapping_summary": {
            "silver_build_id": build_id,
            "mapped_rows": len(mapped),
            "unique_offer_keys": len(set(offer_keys)),
            "transport_types": dict(Counter(row["transport_type"] for row in mapped)),
            "route_screening_statuses": dict(
                Counter(row["route_screening_status"] for row in mapped)
            ),
            "quality_counts": dict(
                Counter(code for row in mapped for code in row["quality_codes"])
            ),
        },
        "build_inputs": build_inputs,
        "spark_schema_verified": True,
        "spark_row_count": spark_rows,
        "silver_mapping_verified": False,
        "verification_note": (
            "Bronze, key uniqueness and explicit Spark schema checked; "
            "See write_result for Iceberg verification; "
            "route screening and Trino verification remain pending."
        ),
    }

    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
