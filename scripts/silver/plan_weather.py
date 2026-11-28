"""Read-only weather Silver PLAN from one explicitly pinned Bronze manifest."""

import argparse
import hashlib
import json
import os
import re
from collections import Counter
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
from travel_intelligence.silver.weather import digest, map_record

TARGET = "travel.silver_v2.weather_daily"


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
    ddl_path = root / "infra/spark/sql/silver_v2_weather.sql"
    ddl = ddl_path.read_text(encoding="utf-8")
    build_inputs = {
        "bronze_pins": [asdict(pin) for pin in pins],
        "planner_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "mapper_sha256": hashlib.sha256(
            (root / "src/travel_intelligence/silver/weather.py").read_bytes()
        ).hexdigest(),
        "source_adapter_sha256": hashlib.sha256(
            (root / "src/travel_intelligence/ingestion/weather.py").read_bytes()
        ).hexdigest(),
        "canonical_json_sha256": hashlib.sha256(
            (root / "src/travel_intelligence/ingestion/tripadvisor.py").read_bytes()
        ).hexdigest(),
        "ddl_sha256": hashlib.sha256(ddl_path.read_bytes()).hexdigest(),
        "contract_version": "weather-source-daily-silver-v1",
    }
    build_id = digest(build_inputs)
    mapped = []
    bronze_keys, observation_keys, daily_keys = set(), set(), set()
    # Exhausting records() also runs Bronze end-of-file reconciliation.
    for record in reader.records(pins):
        bronze_key = (record["batch_id"], record["source_row_index"])
        row = map_record(record, build_id)
        daily_key = (row["source_point_sk"], row["source_date"])
        if (
            bronze_key in bronze_keys or row["observation_sk"] in observation_keys
            or daily_key in daily_keys
        ):
            raise ValueError("Duplicate Bronze/Silver/source-point day key")
        bronze_keys.add(bronze_key)
        observation_keys.add(row["observation_sk"])
        daily_keys.add(daily_key)
        mapped.append(row)
    if not mapped:
        raise ValueError("Weather Bronze batch is empty")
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
            raise ValueError("Weather mapping fields differ from DDL")
        # Bound driver-created partitions; do not change global Spark settings.
        partitions = max(1, min(64, (len(mapped) + 1999) // 2000))
        source_rows = spark.sparkContext.parallelize(mapped, partitions)
        frame = spark.createDataFrame(source_rows, schema).cache()
        spark_count = frame.count()
        spark_unique = frame.select("observation_sk").distinct().count()
        if spark_count != len(mapped) or spark_unique != len(mapped):
            raise ValueError("Weather Spark count/key reconciliation failed")
        if spark.catalog.tableExists(TARGET):
            def signature(value):
                return [
                    (field.name, field.dataType.simpleString(), field.nullable)
                    for field in value
                ]
            if signature(spark.table(TARGET).schema) != signature(schema):
                raise ValueError("Existing weather schema differs; inspect first")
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
            "quality_counts": dict(Counter(
                code for row in mapped for code in row["quality_codes"]
            )),
            "spark_schema_verified": True, "ddl_schema_verified": True,
            "spark_row_count": spark_count, "spark_unique_keys": spark_unique,
            "iceberg_write_verified": False, "trino_verified": False,
            "ready_for_dashboard": False,
            "note": (
                "No table created or data written. Numeric source values and "
                "calendar dates retained without unit/timezone conversion. "
                "Source point identifiers are not canonical province identifiers."
            ),
        }, ensure_ascii=True, indent=2))
    finally:
        if frame is not None:
            frame.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
