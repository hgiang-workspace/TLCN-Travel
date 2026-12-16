#!/usr/bin/env python3
"""Create missing v2 tables from repository DDL; never alter or load data."""

import argparse
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

ROOT = Path(__file__).resolve().parents[2]
DDL_FILES = (
    "infra/spark/sql/silver_v2_tripadvisor_proposal.sql",
    "infra/spark/sql/silver_v2_multisource_mvp_proposal.sql",
    "infra/spark/sql/gold_v2_tripadvisor_mvp_proposal.sql",
    "infra/spark/sql/gold_v2_region_province.sql",
    "infra/spark/sql/gold_v2_destination.sql",
    "infra/spark/sql/gold_v2_osm_geography.sql",
)


def definitions():
    from scripts.gold.build_dim_geography import DDL

    text = "\n".join((ROOT / path).read_text() for path in DDL_FILES) + "\n" + DDL
    text = re.sub(r"--[^\n]*", "", text)
    tables = {}
    for match in re.finditer(
        r"CREATE TABLE (travel\.(?:silver_v2|gold_v2)\.[a-z_]+)\s*"
        r"\((.*?)\)\s*USING iceberg",
        text,
        flags=re.S,
    ):
        table, columns = match.groups()
        if table in tables:
            raise ValueError(f"Duplicate DDL: {table}")
        tables[table] = (columns.strip(), match.group(0))
    if len(tables) != 23:
        raise ValueError("Expected repository DDL for 14 Silver and 9 Gold tables")
    return tables


def signature(schema):
    return [(f.name, f.dataType.simpleString(), f.nullable) for f in schema.fields]


def bootstrap(spark, *, execute=False, osm_geography_only=False):
    from pyspark.sql.types import StructType

    tables = definitions()
    if osm_geography_only:
        tables = {
            name: tables[name]
            for name in (
                "travel.gold_v2.destination_boundary",
                "travel.gold_v2.osm_place_destination",
            )
        }
    expected = {
        table: StructType.fromJson(
            json.loads(
                spark._jsparkSession.sessionState()
                .sqlParser()
                .parseTableSchema(columns)
                .json()
            )
        )
        for table, (columns, _) in tables.items()
    }
    missing = []
    for table, schema in expected.items():
        if spark.catalog.tableExists(table):
            if signature(spark.table(table).schema) != signature(schema):
                hint = (
                    "; run scripts/setup/migrate_destination_province.py in PLAN mode, "
                    "then --execute after review"
                    if table == "travel.gold_v2.destination" else ""
                )
                raise ValueError(
                    f"Schema conflict: {table}; no table changes applied{hint}"
                )
        else:
            missing.append(table)
    created = []
    try:
        if execute and missing:
            for namespace in sorted({t.rsplit(".", 1)[0] for t in missing}):
                spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
            for table in missing:
                # Never use IF NOT EXISTS to hide a conflicting concurrent create.
                spark.sql(tables[table][1])
                created.append(table)
                if signature(spark.table(table).schema) != signature(expected[table]):
                    raise ValueError(f"Created schema mismatch: {table}")
    except BaseException:
        print(
            json.dumps({"state": "PARTIAL_UNVERIFIED", "created_tables": created}),
            flush=True,
        )
        raise
    return {
        "state": "VERIFIED" if execute else "PLAN",
        "tables": len(tables),
        "existing_tables": len(tables) - len(missing),
        "missing_tables": missing,
        "created_tables": created,
        "data_writes": False,
    }


def main():
    from scripts.smoke.spark_iceberg_smoke import build_spark

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--osm-geography-only", action="store_true")
    args = parser.parse_args()
    spark = build_spark()
    try:
        result = bootstrap(
            spark, execute=args.execute, osm_geography_only=args.osm_geography_only
        )
        print(json.dumps(result, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
