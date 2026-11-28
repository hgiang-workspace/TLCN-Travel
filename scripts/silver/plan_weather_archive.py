"""Read-only native weather API Silver PLAN; reuse the unchanged daily table DDL."""

import argparse
import hashlib
import json
import os
import re
from dataclasses import asdict
from pathlib import Path

from minio import Minio
from pyspark.sql.types import StructType

from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.ingestion.bronze_read import (
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.silver.weather import digest
from travel_intelligence.silver.weather_archive import map_record

TARGET = "travel.silver_v2.weather_daily"
SOURCE_FILES = {
    "planner_sha256": "scripts/silver/plan_weather_archive.py",
    "mapper_sha256": "src/travel_intelligence/silver/weather_archive.py",
    "source_adapter_sha256": "src/travel_intelligence/ingestion/weather_archive.py",
    "capture_validator_sha256": (
        "src/travel_intelligence/ingestion/open_meteo_capture.py"
    ),
    "request_spec_sha256": "src/travel_intelligence/ingestion/open_meteo_request.py",
    "shared_digest_sha256": "src/travel_intelligence/silver/weather.py",
    "csv_adapter_sha256": "src/travel_intelligence/ingestion/weather.py",
    "canonical_json_sha256": "src/travel_intelligence/ingestion/tripadvisor.py",
    "ddl_sha256": "infra/spark/sql/silver_v2_weather.sql",
}


def signature(schema):
    return [
        (field.name, field.dataType.simpleString(), field.nullable) for field in schema
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-key", required=True)
    args = parser.parse_args()
    client = Minio(
        os.environ.get("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"], secure=False,
    )
    store = MinioObjectStore(client, os.environ.get("S3_BUCKET", "travel-lakehouse"))
    pins = pin_bronze_objects(store, [args.manifest_key])
    reader = BronzeSnapshotReader(store, allowed_sources=("open_meteo",))
    reader.verify(pins)
    root = Path(__file__).resolve().parents[2]
    code_hashes = {
        key: hashlib.sha256((root / relative).read_bytes()).hexdigest()
        for key, relative in SOURCE_FILES.items()
    }
    ddl = (root / SOURCE_FILES["ddl_sha256"]).read_text(encoding="utf-8")
    build_inputs = {
        "bronze_pins": [asdict(pin) for pin in pins], **code_hashes,
        "contract_version": "weather-api-daily-silver-v1",
        "coordinate_basis": "requested_source_point",
    }
    build_id = digest(build_inputs)
    mapped = []
    bronze_keys, observation_keys, daily_keys = set(), set(), set()
    for record in reader.records(pins):
        row = map_record(record, build_id)
        bronze_key = (record["batch_id"], record["source_row_index"])
        daily_key = (row["source_point_sk"], row["source_date"])
        if (
            bronze_key in bronze_keys or row["observation_sk"] in observation_keys
            or daily_key in daily_keys
        ):
            raise ValueError("Duplicate native weather Bronze/Silver/point-day key")
        bronze_keys.add(bronze_key)
        observation_keys.add(row["observation_sk"])
        daily_keys.add(daily_key)
        mapped.append(row)
    if not mapped:
        raise ValueError("Native weather Bronze batch is empty")
    reader.verify(pins)
    match = re.search(r"weather_daily\s*\((.*?)\)\s*USING", ddl, re.S)
    if not match:
        raise ValueError("Unexpected weather Silver DDL")
    spark = build_spark()
    frame = None
    try:
        parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(
            match.group(1)
        )
        schema = StructType.fromJson(json.loads(parsed.json()))
        if any(set(row) != set(schema.fieldNames()) for row in mapped):
            raise ValueError("Native weather mapping fields differ from existing DDL")
        partitions = max(1, min(64, (len(mapped) + 1999) // 2000))
        frame = spark.createDataFrame(
            spark.sparkContext.parallelize(mapped, partitions), schema,
        ).cache()
        spark_count = frame.count()
        spark_unique = frame.select("observation_sk").distinct().count()
        if spark_count != len(mapped) or spark_unique != len(mapped):
            raise ValueError("Native weather Spark count/key reconciliation failed")
        if spark.catalog.tableExists(TARGET):
            if signature(spark.table(TARGET).schema) != signature(schema):
                raise ValueError("Existing weather schema differs; inspect first")
        for key, relative in SOURCE_FILES.items():
            if hashlib.sha256((root / relative).read_bytes()).hexdigest() != (
                code_hashes[key]
            ):
                raise ValueError(f"Native weather code/DDL changed: {relative}")
        reader.verify(pins)
        print(json.dumps({
            "mode": "PLAN", "writes_authorized": False, "target": TARGET,
            "silver_build_id": build_id, "build_inputs": build_inputs,
            "bronze_pins": [asdict(pin) for pin in pins],
            "bronze_rows": len(bronze_keys), "mapped_rows": len(mapped),
            "unique_keys": len(observation_keys),
            "source_point_count": len({row["source_point_sk"] for row in mapped}),
            "first_date": min(row["source_date"] for row in mapped).isoformat(),
            "last_date": max(row["source_date"] for row in mapped).isoformat(),
            "unknown_unit_rows": sum(not row["units_verified"] for row in mapped),
            "unknown_timezone_rows": sum(
                not row["date_timezone_verified"] for row in mapped
            ),
            "coordinate_basis": "requested_source_point",
            "returned_grid_coordinates_preserved_in": "pinned_bronze_payload",
            "geography_mapping_applied": False,
            "spark_schema_verified": True, "ddl_schema_verified": True,
            "spark_row_count": spark_count, "spark_unique_keys": spark_unique,
            "iceberg_write_verified": False, "trino_verified": False,
            "ready_for_dashboard": False,
            "note": (
                "No data written. Native source dates and Celsius/mm retained. "
                "Coordinates identify the requested source point, not a station "
                "or province mean. Do not mix this build with the old CSV build."
            ),
        }, ensure_ascii=True, indent=2))
    finally:
        if frame is not None:
            frame.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
