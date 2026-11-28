"""Check or explicitly commit the exact previously verified native weather PLAN."""

import argparse
import hashlib
import json
import os
import re
from pathlib import Path

from minio import Minio
from pyspark.sql.types import StructType

from scripts.silver import commit_weather as shared_writer
from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.ingestion.bronze_read import (
    BronzeObjectPin,
    BronzeSnapshotReader,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.silver.weather_archive import map_record
from travel_intelligence.silver.weather_archive_commit import TARGET, read_verified_plan


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--plan-report", type=Path,
        default=Path("artifacts/weather-archive-silver-plan.json"),
    )
    parser.add_argument("--expected-build-id", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    plan, plan_hash = read_verified_plan(
        args.plan_report, args.expected_build_id, root,
    )
    if shared_writer.TARGET != TARGET:
        raise ValueError("Shared weather writer target differs; inspect first")
    execution_files = {
        "writer_sha256": Path(__file__),
        "shared_writer_sha256": root / "scripts/silver/commit_weather.py",
        "plan_verifier_sha256": (
            root / "src/travel_intelligence/silver/weather_archive_commit.py"
        ),
    }
    execution_hashes = {
        key: hashlib.sha256(path.read_bytes()).hexdigest()
        for key, path in execution_files.items()
    }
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
            raise ValueError("Duplicate native weather Bronze/Silver/point-day key")
        bronze_keys.add(bronze_key)
        observation_keys.add(row["observation_sk"])
        daily_keys.add(daily_key)
        mapped.append(row)
    if len(mapped) != plan["mapped_rows"]:
        raise ValueError("Native weather commit row count differs from PLAN")
    points = len({row["source_point_sk"] for row in mapped})
    first = min(row["source_date"] for row in mapped).isoformat()
    last = max(row["source_date"] for row in mapped).isoformat()
    if (
        points != plan["source_point_count"]
        or first != plan["first_date"] or last != plan["last_date"]
        or any(
            not row["units_verified"] or not row["date_timezone_verified"]
            for row in mapped
        )
    ):
        raise ValueError("Native weather point/date/metadata differs from PLAN")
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
            raise ValueError("Native weather mapping fields differ from DDL")
        partitions = max(1, min(64, (len(mapped) + 1999) // 2000))
        frame = spark.createDataFrame(
            spark.sparkContext.parallelize(mapped, partitions), schema,
        ).cache()
        count = frame.count()
        if count != plan["mapped_rows"] or frame.select(
            "observation_sk"
        ).distinct().count() != count:
            raise ValueError("Native weather Spark counts differ from PLAN")
        if spark.catalog.tableExists(TARGET):
            if shared_writer.signature(spark.table(TARGET).schema) != (
                shared_writer.signature(schema)
            ):
                raise ValueError("Existing weather schema differs; inspect first")
        write_result = {
            "status": "plan_only", "snapshot_id": None,
            "spark_snapshot_verified": False,
        }
        _, current_hash = read_verified_plan(
            args.plan_report, args.expected_build_id, root,
        )
        if current_hash != plan_hash:
            raise ValueError("Native weather PLAN report changed; refusing commit")
        for key, path in execution_files.items():
            if hashlib.sha256(path.read_bytes()).hexdigest() != execution_hashes[key]:
                raise ValueError("Weather commit code changed during validation")
        reader.verify(pins)
        if args.execute_writes:
            write_result = shared_writer.write_verified(
                spark, frame, ddl, build_id, count,
            )
        print(json.dumps({
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "writes_authorized": args.execute_writes, "target": TARGET,
            "silver_build_id": build_id, "build_inputs": plan["build_inputs"],
            "plan_report_sha256": plan_hash, **execution_hashes,
            "mapped_rows": count, "unique_keys": len(observation_keys),
            "source_point_count": points, "first_date": first, "last_date": last,
            "unknown_unit_rows": 0, "unknown_timezone_rows": 0,
            "coordinate_basis": "requested_source_point",
            "spark_schema_verified": True, "ddl_schema_verified": True,
            "write_result": write_result, "trino_verified": False,
            "ready_for_dashboard": False,
            "note": (
                "API build only; old CSV rows unchanged. Snapshot IDs are strings "
                "to preserve 64-bit precision. Gold/Trino verification is pending."
            ),
        }, ensure_ascii=True, indent=2))
    finally:
        if frame is not None:
            frame.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
