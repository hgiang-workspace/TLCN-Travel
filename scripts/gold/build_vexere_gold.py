"""Plan a transport Gold build from a pinned Silver snapshot."""

import argparse
import hashlib
import json
import re
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from scripts.gold.build_google_trends_gold import write_gold_build
from scripts.smoke.spark_iceberg_smoke import build_spark

SOURCE = "travel.silver_v2.vexere_offer_reviewed"
TARGET = "travel.gold_v2.fact_transport_offer"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-snapshot-id", type=int, required=True)
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
    args = parser.parse_args()
    if not 0 < args.silver_snapshot_id <= 2**63 - 1:
        parser.error("Silver snapshot must be a positive BIGINT")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", args.silver_build_id):
        parser.error("Invalid Silver build ID")

    root = Path(__file__).resolve().parents[2]
    ddl_path = root / "infra/spark/sql/gold_v2_vexere.sql"

    build_inputs = {
        "source": SOURCE,
        "silver_snapshot_id": args.silver_snapshot_id,
        "silver_build_id": args.silver_build_id,
        "builder_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "writer_sha256": hashlib.sha256(
            Path(write_gold_build.__code__.co_filename).read_bytes()
        ).hexdigest(),
        "ddl_sha256": hashlib.sha256(ddl_path.read_bytes()).hexdigest(),
        "contract_version": "vexere-gold-v2",
    }
    gold_build_id = (
        "sha256:"
        + hashlib.sha256(
            json.dumps(
                build_inputs,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()
    )

    if args.expected_build_id is not None and args.expected_build_id != gold_build_id:
        raise ValueError("Gold build ID differs from expected build")
    spark = build_spark()
    try:
        spark.sparkContext.setLogLevel("WARN")
        spark.conf.set("spark.sql.session.timeZone", "UTC")

        source = (
            spark.read.option("snapshot-id", str(args.silver_snapshot_id))
            .table(SOURCE)
            .where(F.col("silver_build_id") == args.silver_build_id)
            .cache()
        )

        source_count = source.count()
        if source_count == 0:
            raise ValueError("Requested Silver build is empty")

        if source.select("offer_sk").distinct().count() != source_count:
            raise ValueError("Duplicate Silver offer keys")

        selected = source.where(
            (F.col("route_screening_status") == "accepted")
            & (F.size("quality_codes") == 0)
            & (F.col("price_vnd") > 0)
            & (F.col("duration_min") > 0)
        )

        gold = selected.select(
            "offer_sk",
            F.lit(gold_build_id).alias("gold_build_id"),
            "silver_build_id",
            F.lit(args.silver_snapshot_id).cast("long").alias("silver_snapshot_id"),
            "requested_origin",
            "requested_destination",
            "pickup_raw",
            "dropoff_raw",
            "transport_type",
            "operator_name",
            "departure_date",
            "collected_at_utc",
            "price_vnd",
            "duration_min",
            "source_url",
            "bronze_manifest_key",
            "route_screening_status",
            "route_screening_method",
        ).cache()

        gold_count = gold.count()
        if gold_count == 0:
            raise ValueError("No eligible records for Gold")

        if gold.select("offer_sk").distinct().count() != gold_count:
            raise ValueError("Duplicate Gold offer keys")

        ddl = ddl_path.read_text(encoding="utf-8")
        match = re.search(r"fact_transport_offer\s*\((.*?)\)\s*USING", ddl, re.S)
        if not match:
            raise ValueError("Unexpected Gold DDL")
        parsed = (
            spark._jsparkSession.sessionState()
            .sqlParser()
            .parseTableSchema(match.group(1))
        )
        expected = StructType.fromJson(json.loads(parsed.json()))

        def types(schema):
            return {field.name: field.dataType.simpleString() for field in schema}

        if types(gold.schema) != types(expected):
            raise ValueError("Gold column names/types differ from DDL")
        required = [field.name for field in expected if not field.nullable]
        if gold.where(" OR ".join(f"{name} IS NULL" for name in required)).limit(1).count():
            raise ValueError("Required Vexere Gold fields are missing")
        result = {"status": "plan_only", "snapshot_id": None}
        if args.execute_writes:
            # Use the contract nullability for Iceberg's required-column checks.
            frame = spark.createDataFrame(gold.select(*expected.fieldNames()).rdd, expected).cache()
            result = write_gold_build(spark, TARGET, ddl, expected, frame, gold_build_id, gold_count)

        summary = [
            row.asDict()
            for row in (
                gold.groupBy(
                    "requested_destination",
                    "transport_type",
                )
                .agg(
                    F.count("*").alias("observed_records"),
                    F.min("price_vnd").alias("min_price_vnd"),
                    F.max("price_vnd").alias("max_price_vnd"),
                    F.min("duration_min").alias("min_duration_minutes"),
                    F.max("duration_min").alias("max_duration_minutes"),
                )
                .orderBy("requested_destination", "transport_type")
                .collect()
            )
        ]

        report = {
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "writes_authorized": args.execute_writes,
            "write_result": result,
            "trino_verified": False,
            "target": TARGET,
            "row_counts": {TARGET: gold_count},
            "gold_build_id": gold_build_id,
            "build_inputs": build_inputs,
            "silver_rows": source_count,
            "eligible_gold_rows": gold_count,
            "excluded_rows": source_count - gold_count,
            "destination_count": gold.select("requested_destination")
            .distinct()
            .count(),
            "route_summary": summary,
            "gold_ddl_verified": True,
            "note": (
                "Automated text screening only; observed records are not unique trips."
            ),
        }
        print(
            json.dumps(
                report,
                ensure_ascii=False,
                indent=None if args.execute_writes else 2,
                default=str,
            ), flush=True,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
