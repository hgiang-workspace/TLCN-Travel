"""Map daily weather source values without inventing units or UTC timestamps."""

import hashlib
import json
import math
import re
from datetime import date

from travel_intelligence.ingestion.tripadvisor import canonical_json, payload_hash
from travel_intelligence.ingestion.weather import (
    FIELDS,
    RECORD_TYPE,
    SOURCE_ID,
    VERSION,
)

QUALITY_CODES = (
    "SOURCE_REQUEST_CONTEXT_UNVERIFIED", "SOURCE_UNITS_UNVERIFIED",
    "SOURCE_DATE_TIMEZONE_UNVERIFIED", "SOURCE_COLLECTION_TIME_MISSING",
)


def digest(value) -> str:
    return "sha256:" + hashlib.sha256(
        canonical_json(value).encode("utf-8")
    ).hexdigest()


def number(raw: dict, field: str) -> float:
    value = raw[field]
    if not isinstance(value, str):
        raise ValueError(f"Expected original CSV string: {field}")
    try:
        result = float(value)
    except ValueError as exc:
        raise ValueError(f"Invalid weather number: {field}") from exc
    if not math.isfinite(result):
        raise ValueError(f"Nonfinite weather number: {field}")
    return result


def map_record(record: dict, build_id: str) -> dict:
    if record["source_id"] != SOURCE_ID or record["record_type"] != RECORD_TYPE:
        raise ValueError("Unexpected weather Bronze source or record type")
    payload = json.loads(record["payload_json"])
    if payload_hash(payload) != record["payload_hash"]:
        raise ValueError("Weather payload hash mismatch")
    if payload.get("adapter_version") != VERSION:
        raise ValueError("Unsupported weather adapter version")
    if payload.get("provider_basis") != "owner_statement":
        raise ValueError("Unexpected weather provider provenance")
    context = payload.get("request_context")
    expected_context = {
        "endpoint", "model", "timezone", "temperature_unit", "rain_unit",
        "collected_at",
    }
    if (
        not isinstance(context, dict) or set(context) != expected_context
        or any(value is not None for value in context.values())
    ):
        raise ValueError("This export requires unverified request context")
    if payload.get("quality_codes") != list(QUALITY_CODES):
        raise ValueError("Unexpected weather quality codes")
    raw = payload.get("source_csv_row")
    if not isinstance(raw, dict) or set(raw) != set(FIELDS):
        raise ValueError("Unexpected weather source CSV fields")
    if any(not isinstance(value, str) for value in raw.values()):
        raise ValueError("Weather source CSV strings were not preserved")
    csv_hash = payload.get("source_csv_sha256")
    row_number = payload.get("source_csv_row_number")
    if (
        not isinstance(csv_hash, str)
        or re.fullmatch(r"[0-9a-f]{64}", csv_hash) is None
        or type(row_number) is not int or row_number < 2
        or record["source_record_id"] != f"csv:{csv_hash}:{row_number}"
    ):
        raise ValueError("Invalid weather source CSV locator")
    if (
        record["source_uri"] is not None
        or record["source_collected_at_raw"] is not None
    ):
        raise ValueError("Unexpected metadata absent from this source export")
    index = record["source_row_index"]
    if type(index) is not int or index < 0:
        raise ValueError("Invalid weather Bronze row index")
    label = raw["province"].strip()
    if not label:
        raise ValueError("Missing weather source location label")
    day = date.fromisoformat(raw["date"])
    if day.isoformat() != raw["date"]:
        raise ValueError("Expected an ISO source calendar date")
    latitude, longitude = number(raw, "latitude"), number(raw, "longitude")
    if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
        raise ValueError("Weather coordinates outside valid ranges")
    low = number(raw, "temperature_2m_min")
    mean = number(raw, "temperature_2m_mean")
    high = number(raw, "temperature_2m_max")
    rain = number(raw, "rain_sum")
    if not low <= mean <= high or rain < 0:
        raise ValueError("Invalid source temperature order or negative rain")
    source_key = digest([record["source_id"], record["batch_id"], index])
    return {
        "observation_sk": digest(["weather_daily_observation", source_key]),
        "silver_build_id": build_id, "source_record_sk": source_key,
        "bronze_batch_id": record["batch_id"],
        "bronze_manifest_key": record["manifest_key"],
        "source_row_index": index, "source_payload_hash": record["payload_hash"],
        "source_file": record["source_file"], "source_uri": None,
        "source_point_sk": digest(["weather_source_point", label, latitude, longitude]),
        "location_label_raw": raw["province"],
        "latitude": latitude, "longitude": longitude,
        "source_date_raw": raw["date"], "source_date": day,
        "temperature_2m_min_source": low, "temperature_2m_mean_source": mean,
        "temperature_2m_max_source": high, "rain_sum_source": rain,
        "temperature_unit": None, "rain_unit": None, "source_timezone": None,
        "source_collected_at_raw": None,
        "units_verified": False, "date_timezone_verified": False,
        "quality_codes": list(QUALITY_CODES),
    }
