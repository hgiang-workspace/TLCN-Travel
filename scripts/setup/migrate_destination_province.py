"""Explicit, resumable destination schema migration; default mode is read-only PLAN."""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.gold.load_destination import (  # noqa: E402
    COLUMNS,
    PROVINCE_TARGET,
    TARGET,
    current_snapshot,
    read_input,
    read_provinces,
    require_table,
    validate_provinces,
    validate_rows,
    verify_inputs,
)
from scripts.setup.iceberg_tables import signature  # noqa: E402

BASE_SCHEMA = [
    ("destination_id", "bigint", False),
    ("name", "string", False),
    ("destination_type", "string", False),
]
OLD_COLUMN = ("parent_destination_id", "bigint", True)


def schema_state(schema):
    fields = signature(schema)
    if fields[:3] != BASE_SCHEMA:
        raise ValueError(f"Unsupported destination schema: {fields}")
    tail = fields[3:]
    has_parent = bool(tail and tail[0] == OLD_COLUMN)
    if has_parent:
        tail = tail[1:]
    if tail not in (
        [],
        [("province_id", "string", True)],
        [("province_id", "string", False)],
    ) or not (has_parent or tail):
        raise ValueError(f"Unsupported destination schema: {fields}")
    return has_parent, bool(tail), tail[0][2] if tail else True


def prepare_rows(existing, csv_rows):
    validate_rows(csv_rows)
    by_id = {row["destination_id"]: row for row in csv_rows}
    projected = []
    for row in existing:
        source = by_id.get(row["destination_id"], row)
        province = source.get("province_id")
        if not province:
            raise ValueError(
                f"CSV must provide province_id for existing ID {row['destination_id']}"
            )
        projected.append(
            {
                **{column: row[column] for column in COLUMNS[:3]},
                "province_id": province,
            }
        )
    validate_rows(projected)
    return sorted(projected, key=lambda row: row["destination_id"])


def verify_rows(spark, expected):
    spark.catalog.refreshTable(TARGET)
    actual = [row.asDict() for row in spark.table(TARGET).select(*COLUMNS).collect()]
    validate_rows(actual)
    if sorted(actual, key=lambda row: row["destination_id"]) != expected:
        raise ValueError("Migration changed destination IDs, values or row count")


def require_province_column(spark):
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession, TARGET
    )
    table.refresh()
    # All retained rows must be backfilled and verified before tightening nullability.
    table.updateSchema().allowIncompatibleChanges().requireColumn(
        "province_id"
    ).commit()
    spark.catalog.refreshTable(TARGET)


def migrate(spark, rows, *, execute=False):
    from scripts.silver.commit_weather import table_write_lock

    if not rows:
        raise ValueError("destination.csv chưa có dữ liệu")
    validate_rows(rows)
    with (
        table_write_lock(spark, PROVINCE_TARGET),
        table_write_lock(spark, TARGET),
    ):
        if not spark.catalog.tableExists(TARGET):
            raise ValueError(f"Missing {TARGET}; run bootstrap instead of migration")
        spark.catalog.refreshTable(TARGET)
        has_parent, has_province, nullable = schema_state(spark.table(TARGET).schema)
        province_rows, inputs = read_provinces(spark)
        validate_provinces(rows, province_rows)
        before = current_snapshot(spark, TARGET)
        existing = [row.asDict() for row in spark.table(TARGET).collect()]
        complete = not has_parent and has_province and not nullable
        if complete:
            validate_rows(existing)
            ordered = sorted(existing, key=lambda row: row["destination_id"])
        else:
            ordered = prepare_rows(existing, rows)
        validate_provinces(ordered, province_rows)
        original = {row["destination_id"]: row for row in existing}
        updates = [
            {"destination_id": row["destination_id"], "province_id": row["province_id"]}
            for row in ordered
            if original[row["destination_id"]].get("province_id") != row["province_id"]
        ]
        actions = []
        if not has_province:
            actions.append("ADD COLUMN province_id STRING")
        if updates:
            actions.append(f"Backfill province_id for {len(updates)} retained rows")
        if nullable:
            actions.append("Require province_id after verified backfill")
        if has_parent:
            actions.append("DROP COLUMN parent_destination_id")
        report = {
            "state": "PLAN",
            "target": TARGET,
            "row_count": len(existing),
            "rows_to_backfill": len(updates),
            "snapshot_before": before,
            "actions": actions,
            "province_inputs": inputs,
            "data_writes": False,
        }
        verify_inputs(spark, before, inputs)
        if not execute:
            return report
        completed = []
        try:
            if not has_province:
                spark.sql(f"ALTER TABLE {TARGET} ADD COLUMN province_id STRING")
                spark.catalog.refreshTable(TARGET)
                completed.append("add_province_id")
            if updates:
                schema = (
                    spark.table(TARGET).select("destination_id", "province_id").schema
                )
                spark.createDataFrame(updates, schema).createOrReplaceTempView(
                    "destination_province_migration"
                )
                verify_inputs(spark, before, inputs)
                spark.sql(
                    f"MERGE INTO {TARGET} t USING destination_province_migration s "
                    "ON t.destination_id = s.destination_id "
                    "WHEN MATCHED AND NOT (t.province_id <=> s.province_id) "
                    "THEN UPDATE SET province_id = s.province_id"
                )
                spark.catalog.refreshTable(TARGET)
                completed.append("backfill_province_id")
            snapshot = current_snapshot(spark, TARGET)
            verify_rows(spark, ordered)
            verify_inputs(spark, snapshot, inputs)
            if nullable:
                require_province_column(spark)
                completed.append("require_province_id")
            verify_inputs(spark, snapshot, inputs)
            if has_parent:
                spark.sql(f"ALTER TABLE {TARGET} DROP COLUMN parent_destination_id")
                spark.catalog.refreshTable(TARGET)
                completed.append("drop_parent_destination_id")
            require_table(spark, "destination")
            verify_rows(spark, ordered)
            verify_inputs(spark, snapshot, inputs)
            if not updates and snapshot != before:
                raise ValueError(
                    "Migration without data changes created a data snapshot"
                )
        except BaseException:
            print(
                json.dumps(
                    {
                        "state": "PARTIAL_UNVERIFIED",
                        "target": TARGET,
                        "completed": completed,
                        "snapshot_before": before,
                    }
                ),
                flush=True,
            )
            raise
        return {
            **report,
            "state": "ALREADY_MIGRATED" if complete else "VERIFIED",
            "data_writes": bool(updates),
            "snapshot_after": snapshot,
            "completed": completed,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    rows, source = read_input()
    from scripts.smoke.spark_iceberg_smoke import build_spark

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        print(
            json.dumps({**migrate(spark, rows, execute=args.execute), **source}),
            flush=True,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
