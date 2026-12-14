"""Validate reference CSVs and merge into tables created by the v2 bootstrap."""

import argparse
import csv
import hashlib
import io
import json
import re
import sys
from contextlib import ExitStack
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
LOGIC_VERSION = "region-province-v1"
COLUMNS = {
    "region": ("region_id", "name"),
    "province": ("province_id", "name", "region_id", "valid_from", "valid_to"),
}
KEYS = {"region": ("region_id",), "province": ("province_id", "valid_from")}
REGIONS = {"north": "Bắc", "central": "Trung", "south": "Nam"}


def fingerprint(value):
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
    return "sha256:" + hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def parse_date(value, column, line):
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    raise ValueError(f"Line {line}: {column} must be a valid YYYY-MM-DD date")


def validate_rows(table, rows):
    seen = set()
    for row in rows:
        if set(row) != set(COLUMNS[table]):
            raise ValueError(f"Invalid columns for {table}")
        for column in COLUMNS[table]:
            if column != "valid_to" and row[column] in (None, ""):
                raise ValueError(f"{table}.{column} is required")
        key = tuple(row[column] for column in KEYS[table])
        if key in seen:
            raise ValueError(f"Duplicate {table} key: {key}")
        seen.add(key)
        if table == "province":
            if type(row["valid_from"]) is not date or (
                row["valid_to"] is not None and type(row["valid_to"]) is not date
            ):
                raise ValueError("Province validity columns must be DATE values")
            if row["valid_to"] is not None and row["valid_to"] < row["valid_from"]:
                raise ValueError("valid_to must not precede valid_from")


def validate_initial_provinces(rows):
    """Rules for the initial 63-province release, separate from the MERGE writer."""
    ids = [row["province_id"] for row in rows]
    if len(rows) != 63 or len(set(ids)) != 63:
        raise ValueError("Initial province CSV requires 63 unique province_id values")
    if ids.count("kien-giang") != 1:
        raise ValueError("Initial province CSV requires exactly one kien-giang")
    if any(
        row["province_id"] == "phu-quoc"
        or row["province_id"].startswith("vn63:")
        or row["name"].casefold() == "phú quốc"
        for row in rows
    ):
        raise ValueError(
            "Initial province CSV forbids phu-quoc, Phú Quốc and vn63: IDs"
        )
    if any(row["valid_from"] != date(2008, 8, 1) for row in rows):
        raise ValueError("Initial province valid_from must be 2008-08-01")


def read_input(table, path=None):
    path = (
        Path(path) if path is not None else ROOT / "configs/geography" / f"{table}.csv"
    )
    raw = path.read_bytes()
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")), strict=True)
    if reader.fieldnames != list(COLUMNS[table]):
        raise ValueError(f"{path}: expected header {','.join(COLUMNS[table])}")
    rows = []
    for line, record in enumerate(reader, start=2):
        if None in record or any(value is None for value in record.values()):
            raise ValueError(f"{path}: line {line} has an incorrect field count")
        row = {key: value.strip() for key, value in record.items()}
        for column in ("valid_from", "valid_to") if table == "province" else ():
            row[column] = (
                None
                if column == "valid_to" and not row[column]
                else parse_date(row[column], column, line)
            )
        rows.append(row)
    validate_rows(table, rows)
    if table == "region":
        if {row["region_id"]: row["name"] for row in rows} != REGIONS:
            raise ValueError(
                "Region CSV must contain exactly north/Bắc, central/Trung, south/Nam"
            )
    else:
        validate_initial_provinces(rows)
    return rows, {
        "source_csv": str(path.resolve()),
        "source_sha256": "sha256:" + hashlib.sha256(raw).hexdigest(),
    }


def current_snapshot(spark, target):
    refs = spark.sql(
        f"SELECT snapshot_id FROM {target}.refs WHERE name = 'main'"
    ).collect()
    if len(refs) > 1:
        raise ValueError(f"Multiple main references for {target}")
    return int(refs[0].snapshot_id) if refs else None


def require_table(spark, table):
    target = f"travel.gold_v2.{table}"
    if not spark.catalog.tableExists(target):
        raise ValueError(
            f"Missing {target}; run scripts/setup/iceberg_tables.py --execute "
            "in the Spark runtime (bootstrap). Assets never create tables."
        )
    from pyspark.sql.types import StructType

    from scripts.setup.iceberg_tables import definitions
    from scripts.silver.commit_weather import signature

    spark.catalog.refreshTable(target)
    columns = definitions()[target][0]
    parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(columns)
    expected = StructType.fromJson(json.loads(parsed.json()))
    if signature(spark.table(target).schema) != signature(expected):
        raise ValueError(f"Schema conflict: {target}; inspect before running bootstrap")
    return expected


def merge_rows(spark, table, rows):
    from scripts.silver.commit_weather import table_write_lock

    validate_rows(table, rows)
    target = f"travel.gold_v2.{table}"
    with ExitStack() as locks:
        if table == "province":
            locks.enter_context(table_write_lock(spark, "travel.gold_v2.region"))
        locks.enter_context(table_write_lock(spark, target))
        schema = require_table(spark, table)
        inputs = {"logic_version": LOGIC_VERSION}
        if table == "province":
            require_table(spark, "region")
            region_rows = [
                row.asDict() for row in spark.table("travel.gold_v2.region").collect()
            ]
            validate_rows("region", region_rows)
            region_ids = {row["region_id"] for row in region_rows}
            missing = sorted({row["region_id"] for row in rows} - region_ids)
            if missing:
                raise ValueError(
                    f"Missing region_id in travel.gold_v2.region: {missing}; "
                    "materialize region first"
                )
            inputs["region_snapshot_id"] = current_snapshot(
                spark, "travel.gold_v2.region"
            )
            inputs["region_fingerprint"] = fingerprint(
                sorted(region_rows, key=lambda r: r["region_id"])
            )

        before = current_snapshot(spark, target)
        existing = [row.asDict() for row in spark.table(target).collect()]
        validate_rows(table, existing)

        def key(row):
            return tuple(row[column] for column in KEYS[table])

        expected = {key(row): row for row in existing}
        changes = [row for row in rows if expected.get(key(row)) != row]
        expected.update({key(row): row for row in rows})
        if changes:
            frame = spark.createDataFrame(rows, schema)
            view = f"{table}_reference_input"
            frame.createOrReplaceTempView(view)
            on = " AND ".join(f"t.{column} = s.{column}" for column in KEYS[table])
            values = [column for column in COLUMNS[table] if column not in KEYS[table]]
            changed = " OR ".join(
                f"NOT (t.{column} <=> s.{column})" for column in values
            )
            assignments = ", ".join(f"t.{column} = s.{column}" for column in values)
            columns = ", ".join(COLUMNS[table])
            source = ", ".join(f"s.{column}" for column in COLUMNS[table])
            if current_snapshot(spark, target) != before:
                raise ValueError(f"Snapshot changed before MERGE: {target}; retry")
            spark.sql(
                f"MERGE INTO {target} t USING {view} s ON {on} "
                f"WHEN MATCHED AND ({changed}) THEN UPDATE SET {assignments} "
                f"WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({source})"
            )
        spark.catalog.refreshTable(target)
        snapshot = current_snapshot(spark, target)
        committed = (
            spark.read.option("snapshot-id", str(snapshot)).table(target)
            if snapshot is not None
            else spark.table(target)
        )
        actual = [row.asDict() for row in committed.collect()]
        validate_rows(table, actual)
        ordered = sorted(expected.values(), key=key)
        if sorted(actual, key=key) != ordered:
            raise ValueError(
                f"Committed snapshot differs from validated data: {target}"
            )
        if not changes and snapshot != before:
            raise ValueError(f"Unchanged input created a new snapshot: {target}")
        return {
            "target": target,
            "status": "written" if changes else "already_present",
            "rows_updated": len(changes),
            "row_count": len(actual),
            "row_counts": {target: len(actual)},
            "snapshot_id": snapshot,
            "data_version": fingerprint(
                {"logic_version": LOGIC_VERSION, "rows": ordered}
            ),
            "build_inputs": inputs,
            "spark_snapshot_verified": True,
        }


def main():
    from scripts.smoke.spark_iceberg_smoke import build_spark

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", choices=tuple(COLUMNS), required=True)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    rows, source = read_input(args.table)
    if not args.execute_writes:
        print(json.dumps({"status": "validated", "row_count": len(rows), **source}))
        return
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        report = merge_rows(spark, args.table, rows)
        print(json.dumps({**report, **source}, ensure_ascii=False), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
