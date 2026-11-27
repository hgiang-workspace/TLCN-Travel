"""Read-only Foody chart projection; unresolved units block publication."""

import argparse
import json

from pyspark.sql import functions as F

from scripts.smoke.spark_iceberg_smoke import build_spark


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-snapshot-id", type=int, required=True)
    parser.add_argument("--silver-build-id", required=True)
    args = parser.parse_args()
    spark = build_spark()
    try:
        source = (
            spark.read.option("snapshot-id", str(args.silver_snapshot_id))
            .table("travel.silver_v2.foody_place_observation")
            .where(F.col("silver_build_id") == args.silver_build_id)
            .cache()
        )
        count = source.count()
        if not count or source.select("observation_sk").distinct().count() != count:
            raise ValueError("Empty or duplicate Silver build")
        selected = (
            source.where(
                F.col("rating_source").isNotNull()
                & ~F.isnan("rating_source")
                & (F.col("price_min_source") >= 0)
                & (F.col("price_max_source") >= F.col("price_min_source"))
                & F.col("name").isNotNull()
                & F.col("source_url").isNotNull()
            )
            .withColumn(
                "price_midpoint_source",
                F.col("price_min_source") / 2 + F.col("price_max_source") / 2,
            )
            .cache()
        )
        candidates = selected.count()
        verified = selected.where(
            F.col("price_unit_verified")
            & F.col("rating_scale_verified")
            & F.col("currency").isNotNull()
            & (F.col("rating_scale") > 0)
            & (F.col("rating_source") >= 0)
            & (F.col("rating_source") <= F.col("rating_scale"))
        ).count()
        duplicate_urls = (
            selected.groupBy("source_url").count().where(F.col("count") > 1).count()
        )
        print(
            json.dumps(
                {
                    "mode": "PLAN",
                    "writes_authorized": False,
                    "silver_snapshot_id": args.silver_snapshot_id,
                    "silver_build_id": args.silver_build_id,
                    "silver_rows": count,
                    "candidate_rows": candidates,
                    "excluded_rows": count - candidates,
                    "verified_candidates": verified,
                    "duplicate_source_url_groups": duplicate_urls,
                    "ready_for_publication": bool(
                        candidates and verified == candidates and duplicate_urls == 0
                    ),
                    "x_axis": "price_midpoint_source: range midpoint, not actual spend",
                    "y_axis": "rating_source",
                    "note": "No inferred currency, scale, or geographic entity mapping",
                },
                ensure_ascii=False,
                indent=2,
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
