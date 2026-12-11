"""Validate an existing weather Silver PLAN before a separate commit command."""

import hashlib
import json
import re
from pathlib import Path

from .weather import digest

TARGET = "travel.silver_v2.weather_daily"
SOURCE_FILES = {
    "planner_sha256": "scripts/silver/plan_weather.py",
    "mapper_sha256": "src/travel_intelligence/silver/weather.py",
    "source_adapter_sha256": "src/travel_intelligence/ingestion/weather.py",
    "canonical_json_sha256": "src/travel_intelligence/ingestion/tripadvisor.py",
    "ddl_sha256": "infra/spark/sql/silver_weather_daily.sql",
}


def read_verified_plan(path: Path, expected_build_id: str, root: Path) -> tuple:
    """Read BOM-compatible JSON and verify the exact prior build/code/input pins."""
    raw = path.read_bytes()
    plan = json.loads(raw.decode("utf-8-sig"))
    if (
        plan.get("mode") != "PLAN" or plan.get("writes_authorized") is not False
        or plan.get("target") != TARGET
        or plan.get("spark_schema_verified") is not True
        or plan.get("ddl_schema_verified") is not True
        or plan.get("ready_for_dashboard") is not False
    ):
        raise ValueError("Expected a verified read-only weather Silver PLAN")
    inputs = plan.get("build_inputs")
    if not isinstance(inputs, dict) or set(inputs) != set(SOURCE_FILES) | {
        "bronze_pins", "contract_version",
    }:
        raise ValueError("Unexpected weather PLAN build inputs")
    if inputs["contract_version"] != "weather-source-daily-silver-v1":
        raise ValueError("Unsupported weather Silver contract")
    if digest(inputs) != expected_build_id or plan.get(
        "silver_build_id"
    ) != expected_build_id:
        raise ValueError("Weather build ID differs from expected PLAN")
    for key, relative in SOURCE_FILES.items():
        if hashlib.sha256((root / relative).read_bytes()).hexdigest() != inputs[key]:
            raise ValueError(f"Weather source/DDL changed since PLAN: {relative}")
    pins = inputs["bronze_pins"]
    if (
        not isinstance(pins, list) or len(pins) != 1
        or pins != plan.get("bronze_pins")
    ):
        raise ValueError("Weather PLAN must contain one consistent Bronze pin")
    pin = pins[0]
    required = {
        "manifest_key", "manifest_sha256", "parquet_key", "parquet_sha256",
    }
    shards = {"parquet_keys", "parquet_sha256s"}
    if not isinstance(pin, dict) or set(pin) not in (required, required | shards):
        raise ValueError("Invalid weather Bronze pin fields")
    for field in ("manifest_key", "parquet_key"):
        if not isinstance(pin[field], str) or not pin[field]:
            raise ValueError("Invalid weather Bronze object key")
    for field in ("manifest_sha256", "parquet_sha256"):
        if not isinstance(pin[field], str) or re.fullmatch(
            r"sha256:[0-9a-f]{64}", pin[field]
        ) is None:
            raise ValueError("Invalid weather Bronze object hash")
    count = plan.get("mapped_rows")
    if type(count) is not int or count <= 0:
        raise ValueError("Weather PLAN needs a positive row count")
    for key in (
        "bronze_rows", "unique_keys", "spark_row_count", "spark_unique_keys",
        "unknown_unit_rows", "unknown_timezone_rows",
    ):
        if type(plan.get(key)) is not int or plan[key] != count:
            raise ValueError(f"Weather PLAN row reconciliation failed: {key}")
    points = plan.get("source_point_count")
    if type(points) is not int or not 0 < points <= count:
        raise ValueError("Invalid weather PLAN source point count")
    return plan, hashlib.sha256(raw).hexdigest()
