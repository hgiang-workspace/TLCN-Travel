"""Check or explicitly append the exact, previously verified weather Silver PLAN."""

import argparse
import hashlib
import json
import os
import re
from pathlib import Path

from minio import Minio
from pyspark.sql.types import StructType

from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.ingestion.bronze_read import (
    BronzeObjectPin,
    BronzeSnapshotReader,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.silver.weather import map_record
from travel_intelligence.silver.weather_commit import TARGET, read_verified_plan


def signature(schema):
    return [
        (field.name, field.dataType.simpleString(), field.nullable) for field in schema
    ]


def write_verified(spark, frame, ddl, build_id, expected_count):
    """Append once or verify an existing build; never replace or delete rows."""
    columns = frame.columns

    def same(actual):
        return (
            actual.count() == expected_count
            and not actual.exceptAll(frame).limit(1).count()
            and not frame.exceptAll(actual).limit(1).count()
        )

    if spark.catalog.tableExists(TARGET):
        if signature(spark.table(TARGET).schema) != signature(frame.schema):
            raise ValueError("Existing weather schema differs; refusing write")
    spark.sql(ddl)
    existing = spark.table(TARGET)
    existing = existing.where(
        existing["silver_build_id"] == build_id
    ).select(*columns)
    if existing.limit(1).count():
        if not same(existing):
            raise ValueError("Existing weather build differs; refusing append")
        status = "already_present"
    else:
        frame.writeTo(TARGET).append()
        status = "written"
    spark.catalog.refreshTable(TARGET)
    refs = spark.sql(
        f"SELECT snapshot_id FROM {TARGET}.refs WHERE name = 'main'"
    ).collect()
    if len(refs) != 1:
        raise ValueError("Cannot resolve weather snapshot; inspect before retry")
    snapshot = str(refs[0]["snapshot_id"])
    committed = spark.read.option("snapshot-id", snapshot).table(TARGET)
    committed = committed.where(
        committed["silver_build_id"] == build_id
    ).select(*columns)
    if not same(committed):
        raise ValueError("Weather snapshot verification failed; inspect before retry")
    return {
        "status": status, "snapshot_id": snapshot, "spark_snapshot_verified": True,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--plan-report", type=Path,
        default=Path("artifacts/weather-silver-plan.json"),
    )
    parser.add_argument("--expected-build-id", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    plan, plan_hash = read_verified_plan(
        args.plan_report, args.expected_build_id, root,
    )
    build_id = plan["silver_build_id"]
    pins = tuple(BronzeObjectPin(**pin) for pin in plan["bronze_pins"])
    client = Minio(
        os.environ.get("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"], secure=False,
    )
    store = MinioObjectStore(client, os.environ.get("S3_BUCKET", "travel-lakehouse"))
    reader = BronzeSnapshotReader(store, allowed_sources=("open_meteo",))
    reader.verify(pins)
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
            raise ValueError("Duplicate weather Bronze/Silver/source day key")
        bronze_keys.add(bronze_key)
        observation_keys.add(row["observation_sk"])
        daily_keys.add(daily_key)
        mapped.append(row)
    if len(mapped) != plan["mapped_rows"]:
        raise ValueError("Weather commit row count differs from PLAN")
    points = len({row["source_point_sk"] for row in mapped})
    if points != plan["source_point_count"]:
        raise ValueError("Weather source point count differs from PLAN")
    first = min(row["source_date"] for row in mapped).isoformat()
    last = max(row["source_date"] for row in mapped).isoformat()
    if first != plan["first_date"] or last != plan["last_date"]:
        raise ValueError("Weather source dates differ from PLAN")
    reader.verify(pins)
    ddl = (root / "infra/spark/sql/silver_v2_weather.sql").read_text(encoding="utf-8")
    match = re.search(r"weather_daily\s*\((.*?)\)\s*USING", ddl, re.S)
    if not match:
        raise ValueError("Unexpected weather DDL")
    spark = build_spark()
    frame = None
    try:
        parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(
            match.group(1)
        )
        schema = StructType.fromJson(json.loads(parsed.json()))
        if any(set(row) != set(schema.fieldNames()) for row in mapped):
            raise ValueError("Weather mapping fields differ from DDL")
        partitions = max(1, min(64, (len(mapped) + 1999) // 2000))
        frame = spark.createDataFrame(
            spark.sparkContext.parallelize(mapped, partitions), schema,
        ).cache()
        count = frame.count()
        if count != plan["mapped_rows"] or frame.select(
            "observation_sk"
        ).distinct().count() != count:
            raise ValueError("Weather Spark counts differ from PLAN")
        if spark.catalog.tableExists(TARGET):
            if signature(spark.table(TARGET).schema) != signature(schema):
                raise ValueError("Existing weather schema differs; inspect first")
        write_result = {
            "status": "plan_only", "snapshot_id": None,
            "spark_snapshot_verified": False,
        }
        if args.execute_writes:
            _, current_hash = read_verified_plan(
                args.plan_report, args.expected_build_id, root,
            )
            if current_hash != plan_hash:
                raise ValueError("Weather PLAN report changed; refusing write")
            reader.verify(pins)
            write_result = write_verified(spark, frame, ddl, build_id, count)
        print(json.dumps({
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "writes_authorized": args.execute_writes, "target": TARGET,
            "silver_build_id": build_id, "build_inputs": plan["build_inputs"],
            "plan_report_sha256": plan_hash,
            "writer_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "plan_verifier_sha256": hashlib.sha256(
                (root / "src/travel_intelligence/silver/weather_commit.py").read_bytes()
            ).hexdigest(),
            "mapped_rows": count, "unique_keys": len(observation_keys),
            "source_point_count": points, "first_date": first, "last_date": last,
            "spark_schema_verified": True, "ddl_schema_verified": True,
            "write_result": write_result, "trino_verified": False,
            "ready_for_dashboard": False,
            "note": "Source units/timezone remain unverified; no conversions made.",
        }, ensure_ascii=True, indent=2))
    finally:
        if frame is not None:
            frame.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
