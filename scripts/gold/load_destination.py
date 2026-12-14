"""Validate destination identities and province references before an Iceberg MERGE."""

import argparse
import csv
import hashlib
import io
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from scripts.gold.load_region_province import (  # noqa: E402
    current_snapshot,
    fingerprint,
    require_table,
)
from scripts.gold.load_region_province import (  # noqa: E402
    validate_rows as validate_reference_rows,
)

TARGET = "travel.gold_v2.destination"
PROVINCE_TARGET = "travel.gold_v2.province"
LOGIC_VERSION = "destination-province-v2"
COLUMNS = ("destination_id", "name", "destination_type", "province_id")
MAX_ID = 2**63 - 1


def parse_id(value, column, line):
    digits = value.lstrip("0")
    if (
        re.fullmatch(r"[0-9]+", value) is None
        or not digits
        or len(digits) > 19
        or int(digits) > MAX_ID
    ):
        raise ValueError(f"Line {line}: {column} must be a positive BIGINT integer")
    return int(digits)


def validate_rows(rows):
    seen = set()
    for row in rows:
        if set(row) != set(COLUMNS):
            raise ValueError("Invalid destination columns")
        key = row["destination_id"]
        if type(key) is not int or not 0 < key <= MAX_ID:
            raise ValueError(
                "destination.destination_id must be a positive BIGINT integer"
            )
        if key in seen:
            raise ValueError(f"Duplicate destination_id: {key}")
        seen.add(key)
        for column in ("name", "destination_type", "province_id"):
            if not isinstance(row[column], str) or not row[column].strip():
                raise ValueError(f"destination.{column} is required for ID {key}")


def validate_provinces(rows, province_rows):
    province_ids = {row["province_id"] for row in province_rows}
    missing = {row["province_id"] for row in rows} - province_ids
    if missing:
        raise ValueError(
            f"Missing province_id in {PROVINCE_TARGET}: {sorted(missing)}; "
            "materialize province first"
        )


def read_provinces(spark):
    require_table(spark, "province")
    snapshot = current_snapshot(spark, PROVINCE_TARGET)
    if snapshot is None:
        raise ValueError(
            f"No data snapshot for {PROVINCE_TARGET}; materialize province first"
        )
    rows = [
        row.asDict()
        for row in spark.read.option("snapshot-id", str(snapshot))
        .table(PROVINCE_TARGET)
        .collect()
    ]
    validate_reference_rows("province", rows)
    if not rows:
        raise ValueError(f"No data in {PROVINCE_TARGET}; materialize province first")
    return rows, {
        "province_snapshot_id": snapshot,
        "province_fingerprint": fingerprint(
            sorted(rows, key=lambda row: (row["province_id"], row["valid_from"]))
        ),
    }


def verify_inputs(spark, before, inputs):
    if current_snapshot(spark, TARGET) != before:
        raise ValueError(f"Snapshot changed before writing: {TARGET}; retry")
    if current_snapshot(spark, PROVINCE_TARGET) != inputs["province_snapshot_id"]:
        raise ValueError(f"Snapshot changed for {PROVINCE_TARGET}; retry")


def read_input(path=None):
    path = (
        Path(path) if path is not None else ROOT / "configs/geography/destination.csv"
    )
    raw = path.read_bytes()
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")), strict=True)
    if reader.fieldnames != list(COLUMNS):
        raise ValueError(f"{path}: expected header {','.join(COLUMNS)}")
    rows = []
    for line, record in enumerate(reader, start=2):
        if None in record or any(value is None for value in record.values()):
            raise ValueError(f"{path}: line {line} has an incorrect field count")
        row = {key: value.strip() for key, value in record.items()}
        row["destination_id"] = parse_id(row["destination_id"], "destination_id", line)
        rows.append(row)
    if not rows:
        raise ValueError("destination.csv chưa có dữ liệu")
    validate_rows(rows)
    return rows, {
        "source_csv": str(path.resolve()),
        "source_sha256": "sha256:" + hashlib.sha256(raw).hexdigest(),
    }


def merge_rows(spark, rows):
    from scripts.silver.commit_weather import table_write_lock

    if not rows:
        raise ValueError("destination.csv chưa có dữ liệu")
    validate_rows(rows)
    with (
        table_write_lock(spark, PROVINCE_TARGET),
        table_write_lock(spark, TARGET),
    ):
        try:
            schema = require_table(spark, "destination")
        except ValueError as exc:
            if str(exc).startswith("Schema conflict:"):
                raise ValueError(
                    f"{exc}; review scripts/setup/migrate_destination_province.py "
                    "before running load_destination"
                ) from exc
            raise
        province_rows, inputs = read_provinces(spark)
        before = current_snapshot(spark, TARGET)
        existing = [row.asDict() for row in spark.table(TARGET).collect()]
        validate_rows(existing)
        expected = {row["destination_id"]: row for row in existing}
        changes = [row for row in rows if expected.get(row["destination_id"]) != row]
        expected.update({row["destination_id"]: row for row in rows})
        ordered = sorted(expected.values(), key=lambda row: row["destination_id"])
        validate_provinces(ordered, province_rows)
        verify_inputs(spark, before, inputs)
        if changes:
            spark.createDataFrame(changes, schema).createOrReplaceTempView(
                "destination_reference_input"
            )
            verify_inputs(spark, before, inputs)
            spark.sql(
                f"MERGE INTO {TARGET} t USING destination_reference_input s "
                "ON t.destination_id = s.destination_id "
                "WHEN MATCHED AND (NOT (t.name <=> s.name) "
                "OR NOT (t.destination_type <=> s.destination_type) "
                "OR NOT (t.province_id <=> s.province_id)) "
                "THEN UPDATE SET name = s.name, destination_type = s.destination_type, "
                "province_id = s.province_id "
                "WHEN NOT MATCHED THEN INSERT "
                "(destination_id, name, destination_type, province_id) "
                "VALUES (s.destination_id, s.name, s.destination_type, "
                "s.province_id)"
            )
        spark.catalog.refreshTable(TARGET)
        snapshot = current_snapshot(spark, TARGET)
        committed = (
            spark.read.option("snapshot-id", str(snapshot)).table(TARGET)
            if snapshot is not None
            else spark.table(TARGET)
        )
        actual = [row.asDict() for row in committed.collect()]
        validate_rows(actual)
        if sorted(actual, key=lambda row: row["destination_id"]) != ordered:
            raise ValueError(
                f"Committed snapshot differs from validated data: {TARGET}"
            )
        if not changes and snapshot != before:
            raise ValueError(f"Unchanged input created a new snapshot: {TARGET}")
        return {
            "target": TARGET,
            "status": "written" if changes else "already_present",
            "rows_updated": len(changes),
            "row_count": len(actual),
            "row_counts": {TARGET: len(actual)},
            "snapshot_id": snapshot,
            "data_version": fingerprint(
                {"logic_version": LOGIC_VERSION, "rows": ordered}
            ),
            "build_inputs": {"logic_version": LOGIC_VERSION, **inputs},
            "spark_snapshot_verified": True,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", choices=("destination",), default="destination")
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    rows, source = read_input()
    if not args.execute_writes:
        print(json.dumps({"status": "validated", "row_count": len(rows), **source}))
        return
    from scripts.smoke.spark_iceberg_smoke import build_spark

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        report = merge_rows(spark, rows)
        print(json.dumps({**report, **source}, ensure_ascii=False), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
