"""Plan a transport Gold build from a pinned Silver snapshot."""

import argparse
import hashlib
import json
import re
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from scripts.smoke.spark_iceberg_smoke import build_spark

SOURCE = "travel.silver_v2.vexere_offer"
TARGET = "travel.gold_v2.fact_transport_offer"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-snapshot-id", type=int, required=True)
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
    args = parser.parse_args()

    root = Path(__file__).resolve().parents[2]
    ddl_path = root / "infra/spark/sql/gold_v2_vexere.sql"

    build_inputs = {
        "source": SOURCE,
        "silver_snapshot_id": args.silver_snapshot_id,
        "silver_build_id": args.silver_build_id,
        "builder_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "ddl_sha256": hashlib.sha256(ddl_path.read_bytes()).hexdigest(),
        "contract_version": "vexere-gold-v1",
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

    spark = build_spark()
    try:
        if args.execute_writes and args.expected_build_id != gold_build_id:
            raise ValueError("WRITE requires expected build ID from current PLAN")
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
        for field in expected:
            if (
                not field.nullable
                and gold.where(F.col(field.name).isNull()).limit(1).count()
            ):
                raise ValueError(f"Required Gold field is NULL: {field.name}")
        if spark.catalog.tableExists(TARGET):
            actual = spark.table(TARGET).schema
            if types(actual) != types(expected) or {
                f.name: f.nullable for f in actual
            } != {f.name: f.nullable for f in expected}:
                raise ValueError("Existing Gold schema differs from DDL")
        gold = gold.select(*expected.fieldNames())
        result = {"status": "plan_only", "snapshot_id": None}
        if args.execute_writes:
            spark.sql(ddl)
            existing = (
                spark.table(TARGET)
                .where(F.col("gold_build_id") == gold_build_id)
                .select(*gold.columns)
            )

            def same(left, right):
                return (
                    left.count() == gold_count
                    and not left.exceptAll(right).limit(1).count()
                    and not right.exceptAll(left).limit(1).count()
                )

            if existing.count():
                if not same(existing, gold):
                    raise ValueError("Existing build differs; refusing write")
                result["status"] = "already_present"
            else:
                gold.writeTo(TARGET).append()
                result["status"] = "written"
            spark.catalog.refreshTable(TARGET)
            refs = spark.sql(
                f"SELECT snapshot_id FROM {TARGET}.refs WHERE name = 'main'"
            ).collect()
            if len(refs) != 1:
                raise ValueError("Cannot resolve Gold snapshot; inspect before retry")
            snapshot_id = int(refs[0]["snapshot_id"])
            committed = (
                spark.read.option("snapshot-id", str(snapshot_id))
                .table(TARGET)
                .where(F.col("gold_build_id") == gold_build_id)
                .select(*gold.columns)
            )
            if not same(committed, gold):
                raise ValueError("Gold verification failed; inspect before retry")
            result.update(snapshot_id=snapshot_id, spark_snapshot_verified=True)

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
                indent=2,
                default=str,
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
