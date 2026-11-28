"""PLAN or explicitly append complete weather months from a pinned Silver build."""

import argparse
import hashlib
import json
import re
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.gold.weather_monthly import aggregate_months
from travel_intelligence.silver.weather import digest

SOURCE = "travel.silver_v2.weather_daily"
TARGET = "travel.gold_v2.fact_weather_monthly"
SOURCE_FILES = {
    "builder_sha256": "scripts/gold/build_weather_gold.py",
    "aggregation_sha256": "src/travel_intelligence/gold/weather_monthly.py",
    "shared_digest_sha256": "src/travel_intelligence/silver/weather.py",
    "csv_adapter_sha256": "src/travel_intelligence/ingestion/weather.py",
    "canonical_json_sha256": "src/travel_intelligence/ingestion/tripadvisor.py",
    "capture_spec_sha256": "src/travel_intelligence/ingestion/open_meteo_capture.py",
    "request_spec_sha256": "src/travel_intelligence/ingestion/open_meteo_request.py",
    "ddl_sha256": "infra/spark/sql/gold_v2_weather.sql",
}


def signature(schema):
    return [
        (field.name, field.dataType.simpleString(), field.nullable) for field in schema
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-snapshot-id", type=int, required=True)
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument("--expected-build-id")
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    if not 0 < args.silver_snapshot_id <= 9223372036854775807:
        raise ValueError("Expected a positive signed 64-bit Iceberg snapshot ID")
    if re.fullmatch(r"sha256:[0-9a-f]{64}", args.silver_build_id) is None:
        raise ValueError("Expected an exact Silver build ID")
    root = Path(__file__).resolve().parents[2]
    code_hashes = {
        key: hashlib.sha256((root / relative).read_bytes()).hexdigest()
        for key, relative in SOURCE_FILES.items()
    }
    build_inputs = {
        "source": SOURCE, "silver_snapshot_id": str(args.silver_snapshot_id),
        "silver_build_id": args.silver_build_id, **code_hashes,
        "contract_version": "weather-monthly-gold-v1",
        "coordinate_basis": "requested_source_point",
        "month_policy": "full_calendar_month_all_temperature_and_rain_days_valid",
        "statistic_precision_decimal_places": 6,
    }
    build_id = digest(build_inputs)
    if args.execute_writes and args.expected_build_id != build_id:
        raise ValueError("WRITE requires expected build ID from current Gold PLAN")
    ddl = (root / SOURCE_FILES["ddl_sha256"]).read_text(encoding="utf-8")
    spark = build_spark()
    source, gold = None, None
    try:
        source = (
            spark.read.option("snapshot-id", str(args.silver_snapshot_id)).table(SOURCE)
            .where(F.col("silver_build_id") == args.silver_build_id).cache()
        )
        records = (row.asDict() for row in source.toLocalIterator())
        rows, summary = aggregate_months(
            records, build_id, args.silver_build_id, str(args.silver_snapshot_id),
        )
        if not rows:
            raise ValueError("No complete eligible weather months; inspect Silver")
        if len({row["weather_month_sk"] for row in rows}) != len(rows):
            raise ValueError("Duplicate Gold weather month keys")
        match = re.search(r"fact_weather_monthly\s*\((.*?)\)\s*USING", ddl, re.S)
        if not match:
            raise ValueError("Unexpected weather Gold DDL")
        parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(
            match.group(1)
        )
        expected = StructType.fromJson(json.loads(parsed.json()))
        if any(set(row) != set(expected.fieldNames()) for row in rows):
            raise ValueError("Monthly weather fields differ from Gold DDL")
        gold = spark.createDataFrame(rows, expected).cache()
        count = gold.count()
        if count != len(rows) or gold.select(
            "weather_month_sk"
        ).distinct().count() != count:
            raise ValueError("Gold weather Spark count/key reconciliation failed")
        if spark.catalog.tableExists(TARGET):
            if signature(spark.table(TARGET).schema) != signature(expected):
                raise ValueError("Existing Gold weather schema differs; inspect first")
        for key, relative in SOURCE_FILES.items():
            if hashlib.sha256((root / relative).read_bytes()).hexdigest() != (
                code_hashes[key]
            ):
                raise ValueError("Weather Gold source/DDL changed during build")
        result = {
            "status": "plan_only", "snapshot_id": None,
            "spark_snapshot_verified": False,
        }
        if args.execute_writes:
            spark.sql(ddl)

            def same(actual):
                return (
                    actual.count() == count
                    and not actual.exceptAll(gold).limit(1).count()
                    and not gold.exceptAll(actual).limit(1).count()
                )

            existing = spark.table(TARGET).where(
                F.col("gold_build_id") == build_id
            ).select(*gold.columns)
            if existing.limit(1).count():
                if not same(existing):
                    raise ValueError("Existing weather Gold differs; refusing write")
                result["status"] = "already_present"
            else:
                gold.writeTo(TARGET).append()
                result["status"] = "written"
            spark.catalog.refreshTable(TARGET)
            refs = spark.sql(
                f"SELECT snapshot_id FROM {TARGET}.refs WHERE name = 'main'"
            ).collect()
            if len(refs) != 1:
                raise ValueError("Cannot resolve Gold weather snapshot; inspect first")
            snapshot = str(refs[0]["snapshot_id"])
            committed = spark.read.option("snapshot-id", snapshot).table(TARGET).where(
                F.col("gold_build_id") == build_id
            ).select(*gold.columns)
            if not same(committed):
                raise ValueError("Gold weather snapshot verification failed")
            result.update(snapshot_id=snapshot, spark_snapshot_verified=True)
        print(json.dumps({
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "writes_authorized": args.execute_writes, "target": TARGET,
            "gold_build_id": build_id, "build_inputs": build_inputs, **summary,
            "first_month": min(row["period_start"] for row in rows).isoformat(),
            "last_month": max(row["period_start"] for row in rows).isoformat(),
            "gold_source_point_count": len({row["source_point_sk"] for row in rows}),
            "gold_ddl_verified": True, "write_result": result,
            "trino_verified": False, "ready_for_dashboard": False,
            "note": (
                "Complete months only: mean of daily mean temperature; sum of daily "
                "rain. Six-decimal precision. Requested source points, not province "
                "means or station measurements. Model is explicitly requested ERA5."
            ),
        }, ensure_ascii=True, indent=2))
    finally:
        if gold is not None:
            gold.unpersist()
        if source is not None:
            source.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
