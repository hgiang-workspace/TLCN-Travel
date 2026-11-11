"""Bounded legacy catalog retirement; no PURGE, CASCADE or file cleanup."""

import argparse
import json

from scripts.smoke.spark_iceberg_smoke import build_spark

LEGACY = {
    "silver": (
        "normalization_run",
        "place",
        "place_rating",
        "review",
        "review_aspect_sentiment",
        "review_enrichment_run",
        "review_index_run",
        "review_sentiment",
        "social_comment",
        "social_content",
        "social_engagement",
        "source_entity_mapping",
        "source_record",
        "tourism_supply",
        "transport_route",
    ),
    "gold": (
        "bridge_entity_geography",
        "bridge_entity_source",
        "dim_date",
        "dim_domain",
        "dim_entity",
        "dim_geography",
        "dim_source",
        "fact_data_coverage",
        "fact_entity_aspect_summary",
        "fact_entity_rating_snapshot",
        "fact_entity_sentiment_summary",
        "fact_market_aspect_summary",
        "fact_market_sentiment_trend",
        "fact_market_summary",
        "gold_build_run",
    ),
}


def inventory(spark, namespace):
    result = {}
    for row in spark.sql(f"SHOW TABLES IN travel.{namespace}").collect():
        table = f"travel.{namespace}.{row.tableName}"
        snapshots = sorted(
            int(item.snapshot_id)
            for item in spark.sql(
                f"SELECT snapshot_id FROM {table}.snapshots"
            ).collect()
        )
        files = sorted(
            {
                item.file_path
                for item in spark.sql(
                    f"SELECT file_path FROM {table}.all_data_files"
                ).collect()
            }
        )
        catalog = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession, table
        )
        result[table] = {
            "snapshots": snapshots,
            "files": files,
            "rows": spark.table(table).count(),
            "schema_id": catalog.schema().schemaId(),
            "location": catalog.location(),
        }
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute-drops", action="store_true")
    args = parser.parse_args()
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    dropped = []
    try:
        protected = {}
        legacy = {}
        for namespace in ("silver_v2", "gold_v2"):
            protected.update(inventory(spark, namespace))
        if len(protected) != 18:
            raise RuntimeError("canonical v2 table inventory changed")
        for namespace, names in LEGACY.items():
            observed = inventory(spark, namespace)
            if set(observed) != {f"travel.{namespace}.{name}" for name in names}:
                raise RuntimeError(f"unexpected legacy table inventory: {namespace}")
            legacy.update(observed)
        protected_files = {
            path for item in protected.values() for path in item["files"]
        }
        legacy_files = {path for item in legacy.values() for path in item["files"]}
        if protected_files & legacy_files:
            raise RuntimeError("legacy and v2 share physical data files")
        for old in legacy.values():
            for current in protected.values():
                a, b = old["location"].rstrip("/"), current["location"].rstrip("/")
                if a == b or a.startswith(b + "/") or b.startswith(a + "/"):
                    raise RuntimeError("legacy and v2 storage locations overlap")
        print(
            json.dumps(
                {
                    "preflight": "PASS",
                    "legacy_tables": sorted(legacy),
                    "v2": {
                        key: {k: v for k, v in value.items() if k != "files"}
                        for key, value in protected.items()
                    },
                    "shared_data_files": 0,
                    "execute_drops": args.execute_drops,
                },
                sort_keys=True,
            ),
            flush=True,
        )
        if not args.execute_drops:
            return
        for namespace in ("gold", "silver"):
            for name in LEGACY[namespace]:
                table = f"travel.{namespace}.{name}"
                spark.sql(f"DROP TABLE {table}")
                dropped.append(table)
                print(json.dumps({"dropped": table}), flush=True)
            spark.sql(f"DROP NAMESPACE travel.{namespace}")
        after = {}
        for namespace in ("silver_v2", "gold_v2"):
            after.update(inventory(spark, namespace))
        if protected != after:
            raise RuntimeError("canonical inventory changed during retirement")
        namespaces = {
            row[0] for row in spark.sql("SHOW NAMESPACES IN travel").collect()
        }
        if {"silver", "gold"} & namespaces:
            raise RuntimeError("legacy namespace remains")
        print(
            json.dumps(
                {
                    "status": "PASS",
                    "dropped": dropped,
                    "v2_snapshots_schemas_rows_files_unchanged": True,
                }
            ),
            flush=True,
        )
    except Exception:
        print(json.dumps({"status": "STOPPED", "dropped": dropped}), flush=True)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
