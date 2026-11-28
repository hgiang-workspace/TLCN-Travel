"""Verify a pinned native API weather Silver PLAN without Spark or network calls."""

import hashlib
import json
import re
from datetime import date
from pathlib import Path

from .weather import digest

TARGET = "travel.silver_v2.weather_daily"
# Keep the already executed planner unchanged: its bytes are part of the build ID.
SOURCE_FILES = {
    "planner_sha256": "scripts/silver/plan_weather_archive.py",
    "mapper_sha256": "src/travel_intelligence/silver/weather_archive.py",
    "source_adapter_sha256": "src/travel_intelligence/ingestion/weather_archive.py",
    "capture_validator_sha256": (
        "src/travel_intelligence/ingestion/open_meteo_capture.py"
    ),
    "request_spec_sha256": "src/travel_intelligence/ingestion/open_meteo_request.py",
    "shared_digest_sha256": "src/travel_intelligence/silver/weather.py",
    "csv_adapter_sha256": "src/travel_intelligence/ingestion/weather.py",
    "canonical_json_sha256": "src/travel_intelligence/ingestion/tripadvisor.py",
    "ddl_sha256": "infra/spark/sql/silver_v2_weather.sql",
}


def read_verified_plan(path: Path, expected_build_id: str, root: Path) -> tuple:
    raw = path.read_bytes()
    plan = json.loads(raw.decode("utf-8-sig"))
    if (
        plan.get("mode") != "PLAN" or plan.get("writes_authorized") is not False
        or plan.get("target") != TARGET
        or plan.get("spark_schema_verified") is not True
        or plan.get("ddl_schema_verified") is not True
        or plan.get("ready_for_dashboard") is not False
        or plan.get("coordinate_basis") != "requested_source_point"
        or plan.get("geography_mapping_applied") is not False
        or plan.get("returned_grid_coordinates_preserved_in") != "pinned_bronze_payload"
    ):
        raise ValueError("Expected verified read-only native weather Silver PLAN")
    inputs = plan.get("build_inputs")
    if not isinstance(inputs, dict) or set(inputs) != set(SOURCE_FILES) | {
        "bronze_pins", "contract_version", "coordinate_basis",
    }:
        raise ValueError("Unexpected native weather build inputs")
    if (
        inputs["contract_version"] != "weather-api-daily-silver-v1"
        or inputs["coordinate_basis"] != "requested_source_point"
    ):
        raise ValueError("Unsupported native weather PLAN contract")
    if (
        digest(inputs) != expected_build_id
        or plan.get("silver_build_id") != expected_build_id
    ):
        raise ValueError("Native weather build ID differs from expected PLAN")
    for key, relative in SOURCE_FILES.items():
        if hashlib.sha256((root / relative).read_bytes()).hexdigest() != inputs[key]:
            raise ValueError(f"Native weather code/DDL changed since PLAN: {relative}")
    pins = inputs["bronze_pins"]
    if (
        not isinstance(pins, list) or len(pins) != 1
        or pins != plan.get("bronze_pins")
    ):
        raise ValueError("Native weather PLAN requires one consistent Bronze pin")
    pin = pins[0]
    if not isinstance(pin, dict) or set(pin) != {
        "manifest_key", "manifest_sha256", "parquet_key", "parquet_sha256",
    }:
        raise ValueError("Invalid native weather Bronze pin fields")
    for field in ("manifest_key", "parquet_key"):
        if not isinstance(pin[field], str) or not pin[field]:
            raise ValueError("Invalid native weather Bronze object key")
    for field in ("manifest_sha256", "parquet_sha256"):
        if not isinstance(pin[field], str) or re.fullmatch(
            r"sha256:[0-9a-f]{64}", pin[field]
        ) is None:
            raise ValueError("Invalid native weather Bronze object hash")
    count = plan.get("mapped_rows")
    if type(count) is not int or count <= 0:
        raise ValueError("Native weather PLAN requires a positive row count")
    for key in ("bronze_rows", "unique_keys", "spark_row_count", "spark_unique_keys"):
        if type(plan.get(key)) is not int or plan[key] != count:
            raise ValueError(f"Native weather PLAN count mismatch: {key}")
    for key in ("unknown_unit_rows", "unknown_timezone_rows"):
        if type(plan.get(key)) is not int or plan[key] != 0:
            raise ValueError(f"Native weather metadata is unverified: {key}")
    points = plan.get("source_point_count")
    if type(points) is not int or not 0 < points <= min(63, count):
        raise ValueError("Invalid native weather source point count")
    first = date.fromisoformat(plan["first_date"])
    last = date.fromisoformat(plan["last_date"])
    if first > last:
        raise ValueError("Invalid native weather date range")
    return plan, hashlib.sha256(raw).hexdigest()
