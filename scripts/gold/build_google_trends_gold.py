"""Build monthly search-interest Gold from pinned Silver."""

import argparse
import hashlib
import json
import re
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from scripts.silver.commit_weather import signature, table_write_lock
from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.ingestion.tripadvisor import canonical_json

SOURCE = "travel.silver_v2.google_trends_monthly"
TARGET = "travel.gold_v2.fact_search_interest_monthly"


def write_gold_build(spark, target, ddl, schema, gold, build_id, count):
    """Serialize compare-and-append and verify the snapshot for this build."""
    with table_write_lock(spark, target):
        if spark.catalog.tableExists(target):
            spark.catalog.refreshTable(target)
            if signature(spark.table(target).schema) != signature(schema):
                raise ValueError(f"Existing {target} schema differs from DDL")
        else:
            spark.sql(ddl)

        existing = spark.table(target).where(F.col("gold_build_id") == build_id)
        status = "already_present"
        if not existing.limit(1).count():
            gold.writeTo(target).option("snapshot-property.gold.build-id", build_id).append()
            status = "written"

        spark.catalog.refreshTable(target)
        snapshots = spark.table(f"{target}.snapshots").where(
            F.col("summary")["gold.build-id"] == build_id
        ).select("snapshot_id").take(2)
        if not snapshots:
            snapshots = spark.table(f"{target}.refs").where(
                F.col("name") == "main"
            ).select("snapshot_id").take(2)
        if len(snapshots) != 1 or snapshots[0]["snapshot_id"] is None:
            raise ValueError(f"Cannot resolve a single Gold snapshot for {target}")

        snapshot_id = str(snapshots[0]["snapshot_id"])
        committed = (
            spark.read.option("snapshot-id", snapshot_id).table(target)
            .where(F.col("gold_build_id") == build_id).select(*gold.columns)
        )
        if (
            committed.count() != count
            or committed.exceptAll(gold).limit(1).count()
            or gold.exceptAll(committed).limit(1).count()
        ):
            raise ValueError(f"Gold snapshot verification failed for {target}")
    return {"status": status, "snapshot_id": snapshot_id, "spark_snapshot_verified": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-snapshot-id", type=int, required=True)
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument("--expected-build-id")
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()

    root = Path(__file__).resolve().parents[2]
    ddl_path = root / "infra/spark/sql/gold_v2_google_trends.sql"
    ddl_bytes = ddl_path.read_bytes()
    ddl = ddl_bytes.decode("utf-8-sig")

    build_inputs = {
        "source": SOURCE,
        "silver_snapshot_id": str(args.silver_snapshot_id),
        "silver_build_id": args.silver_build_id,
        "builder_sha256": hashlib.sha256(
            Path(__file__).read_bytes()
        ).hexdigest(),
        "ddl_sha256": hashlib.sha256(ddl_bytes).hexdigest(),
        "contract_version": "google-trends-gold-v1",
    }
    build_id = "sha256:" + hashlib.sha256(
        canonical_json(build_inputs).encode("utf-8")
    ).hexdigest()

    if args.expected_build_id is not None and args.expected_build_id != build_id:
        raise ValueError("Gold build differs from the supplied expected build")
    spark = build_spark()
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")

        source = (
            spark.read.option("snapshot-id", str(args.silver_snapshot_id))
            .table(SOURCE)
            .where(F.col("silver_build_id") == args.silver_build_id)
            .cache()
        )
        source_count = source.count()

        if not source_count:
            raise ValueError("Requested Silver build is empty")

        if source.select("observation_sk").distinct().count() != source_count:
            raise ValueError("Duplicate Silver observation keys")

        selected = source.where(
            ~F.col("period_open_at_collection")
            & (
                F.col("source_is_partial").isNull()
                | ~F.col("source_is_partial")
            )
        )

        if selected.where(
            F.col("interest_score").isNull()
            | ~F.col("interest_score").between(0, 100)
        ).limit(1).count():
            raise ValueError("Invalid interest score")

        if selected.where(
            F.col("normalization_scope")
            != "single_keyword_full_requested_window"
        ).limit(1).count():
            raise ValueError("Unexpected normalization scope")

        if (
            selected.groupBy("normalization_group", "period_start")
            .count()
            .where(F.col("count") > 1)
            .limit(1)
            .count()
        ):
            raise ValueError("Duplicate series/month requires resolution")

        gold = selected.select(
            "observation_sk",
            F.lit(build_id).alias("gold_build_id"),
            "geo_id",
            "geo_name",
            "keyword",
            "search_geo",
            "category",
            "search_property",
            "timezone_minutes",
            "period_start",
            "interest_score",
            "request_start",
            "request_end",
            "normalization_group",
            "normalization_scope",
            "collected_at_utc",
            "source_is_partial",
            "silver_build_id",
            F.lit(args.silver_snapshot_id).cast("long").alias(
                "silver_snapshot_id"
            ),
            "bronze_manifest_key",
            "source_payload_hash",
        ).cache()

        gold_count = gold.count()
        if not gold_count:
            raise ValueError("No eligible Gold observations")

        match = re.search(
            r"fact_search_interest_monthly\s*\((.*?)\)\s*USING",
            ddl,
            re.S,
        )
        if not match:
            raise ValueError("Unexpected Gold DDL")

        parsed = (
            spark._jsparkSession.sessionState()
            .sqlParser()
            .parseTableSchema(match.group(1))
        )
        expected = StructType.fromJson(json.loads(parsed.json()))

        def types(schema):
            return {
                field.name: field.dataType.simpleString()
                for field in schema
            }

        def signature(schema):
            return [
                (field.name, field.dataType.simpleString(), field.nullable)
                for field in schema
            ]

        if types(gold.schema) != types(expected):
            raise ValueError("Gold fields/types differ from DDL")

        for field in expected:
            if (
                not field.nullable
                and gold.where(F.col(field.name).isNull()).limit(1).count()
            ):
                raise ValueError(f"Required field is NULL: {field.name}")

        if spark.catalog.tableExists(TARGET):
            if signature(spark.table(TARGET).schema) != signature(expected):
                raise ValueError("Existing Gold schema differs; stopping")

        gold = gold.select(*expected.fieldNames())

        result = {"status": "plan_only", "snapshot_id": None, "spark_snapshot_verified": False}
        if args.execute_writes:
            result = write_gold_build(spark, TARGET, ddl, expected, gold, build_id, gold_count)

        coverage = gold.agg(
            F.min("period_start").alias("first_month"),
            F.max("period_start").alias("last_month"),
            F.countDistinct("normalization_group").alias("series_count"),
        ).first().asDict()

        print(json.dumps({
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "target": TARGET,
            "gold_build_id": build_id,
            "build_inputs": build_inputs,
            "silver_rows": source_count,
            "gold_rows": gold_count,
            "excluded_rows": source_count - gold_count,
            **coverage,
            "gold_ddl_verified": True,
            "row_counts": {TARGET: gold_count},
            "write_result": result,
            "trino_verified": False,
        }, ensure_ascii=True, indent=None if args.execute_writes else 2, default=str))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
