"""Read-only province/region aggregation from pinned Foody Silver."""

import argparse
import csv
import hashlib
import json
from pathlib import Path

from pyspark.sql import functions as F

from scripts.smoke.spark_iceberg_smoke import build_spark

SOURCE = "travel.silver_v2.foody_place_observation"


def plan(args):
    mapping_bytes = args.mapping.read_bytes()
    mapping = list(csv.DictReader(mapping_bytes.decode("utf-8-sig").splitlines()))
    if len(mapping) != 64 or len({r["source_label"] for r in mapping}) != 64:
        raise ValueError("Expected 64 unique source labels")
    provinces = {}
    for row in mapping:
        if not all(row.values()):
            raise ValueError("Empty mapping field")
        identity = (row["province_name"], row["region_id"], row["region_name"])
        if provinces.setdefault(row["province_id"], identity) != identity:
            raise ValueError("Province has conflicting name or region")
        if row["region_id"] not in {"north", "central", "south"}:
            raise ValueError("Unknown region")
    if len(provinces) != 63:
        raise ValueError("Expected 63 provinces")

    inputs = {
        "source": SOURCE,
        "silver_snapshot_id": args.silver_snapshot_id,
        "silver_build_id": args.silver_build_id,
        "mapping_sha256": hashlib.sha256(mapping_bytes).hexdigest(),
        "planner_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "contract_version": "foody-geography-plan-v1",
    }
    spark = build_spark()
    try:
        source = (
            spark.read.option("snapshot-id", str(args.silver_snapshot_id))
            .table(SOURCE)
            .where(F.col("silver_build_id") == args.silver_build_id)
            .cache()
        )
        count = source.count()
        if not count or source.select("observation_sk").distinct().count() != count:
            raise ValueError("Empty build or duplicate observation keys")
        if source.where(F.col("observation_sk").isNull()).limit(1).count():
            raise ValueError("NULL observation key")
        if source.groupBy("source_url").count().where("count > 1").limit(1).count():
            raise ValueError("Duplicate source URLs require resolution")
        label = F.coalesce(
            F.when(F.length(F.trim("province_raw")) > 0, F.trim("province_raw")),
            F.when(F.length(F.trim("city_raw")) > 0, F.trim("city_raw")),
        )
        joined = source.withColumn("source_label", label).join(
            spark.createDataFrame(mapping), "source_label", "left"
        ).cache()
        unmapped = joined.where("province_id IS NULL").count()
        if unmapped:
            raise ValueError(f"Unmapped geography: {unmapped} observations")
        if joined.count() != count:
            raise ValueError("Mapping join changed row count")
        valid_rating = F.coalesce(
            F.col("rating_scale_verified") & (F.col("rating_scale") == 10)
            & F.col("rating_source").between(0, 10), F.lit(False),
        )
        valid_price = F.coalesce(
            F.col("price_unit_verified") & (F.col("currency") == "VND")
            & (F.col("price_min_source") >= 0)
            & (F.col("price_max_source") >= F.col("price_min_source"))
            & (F.col("price_max_source") < F.lit(float("inf"))), F.lit(False),
        )
        measures = [
            F.count("*").alias("place_count"),
            F.sum(F.when(valid_rating, 1).otherwise(0)).alias("rated_place_count"),
            F.sum(F.when(valid_rating, F.col("rating_source"))).alias("rating_sum"),
            F.avg(F.when(valid_rating, F.col("rating_source"))).alias("rating_mean"),
            F.sum(F.when(valid_price, 1).otherwise(0)).alias("priced_place_count"),
        ]
        province_rows = joined.groupBy(
            "province_id", "province_name", "region_id", "region_name"
        ).agg(*measures).orderBy("province_id").collect()
        # Aggregate region from observations, never from province means.
        region_rows = joined.groupBy("region_id", "region_name").agg(
            *measures
        ).orderBy("region_id").collect()
        if sum(r.place_count for r in province_rows) != count:
            raise ValueError("Province totals differ from Silver")
        if sum(r.place_count for r in region_rows) != count:
            raise ValueError("Region totals differ from Silver")
        report = {
            "mode": "PLAN", "writes_authorized": False,
            "build_inputs": inputs,
            "plan_id": "sha256:" + hashlib.sha256(json.dumps(
                inputs, sort_keys=True, separators=(",", ":")
            ).encode()).hexdigest(),
            "silver_rows": count, "unmapped_rows": unmapped,
            "province_count": len(province_rows),
            "province_summary": [r.asDict() for r in province_rows],
            "region_summary": [r.asDict() for r in region_rows],
            "note": "Source-label rollup; observation count, not market coverage. "
            "No coordinate/address verification or cross-URL entity deduplication.",
        }
        return report
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-snapshot-id", type=int, required=True)
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument(
        "--mapping", type=Path,
        default=Path(__file__).resolve().parents[2]
        / "configs/geography/foody_province_63.csv",
    )
    args = parser.parse_args()
    print(json.dumps(plan(args), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
