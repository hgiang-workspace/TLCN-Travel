"""Native API mapping fixtures; no Spark, MinIO or live provider requests."""

import hashlib
import json
import re
from datetime import date
from pathlib import Path
from urllib.parse import urlencode

import pytest

from travel_intelligence.ingestion.open_meteo_capture import (
    FIXED_PARAMETERS,
    validate_response,
)
from travel_intelligence.ingestion.open_meteo_request import DAILY, ENDPOINT
from travel_intelligence.ingestion.tripadvisor import canonical_json, payload_hash
from travel_intelligence.ingestion.weather_archive import RECORD_TYPE, VERSION
from travel_intelligence.silver.weather import digest, map_record as map_csv
from travel_intelligence.silver.weather_archive import map_record


def bronze_record():
    params = {
        "latitude": "10.0", "longitude": "106.0",
        "start_date": "2020-01-01", "end_date": "2020-01-02", **FIXED_PARAMETERS,
    }
    point = {
        "location_label_raw": "Fixture label", "requested_latitude": 10.0,
        "requested_longitude": 106.0, "request_parameters": params,
        "request_url": ENDPOINT + "?" + urlencode(params),
        "reference_csv": "fixture.csv", "reference_csv_sha256": "a" * 64,
    }
    response = {
        "latitude": 10.25, "longitude": 106.25,
        "timezone": "Asia/Ho_Chi_Minh", "utc_offset_seconds": 25200,
        "daily_units": {
            "time": "iso8601",
            **{field: "mm" if field == "rain_sum" else "°C" for field in DAILY},
        },
        "daily": {
            "time": ["2020-01-01", "2020-01-02"],
            "temperature_2m_min": [20, 21], "temperature_2m_mean": [25, 26],
            "temperature_2m_max": [30, 31], "rain_sum": [0, 1.25],
        },
    }
    response_hash = hashlib.sha256(canonical_json(response).encode()).hexdigest()
    collected = "2026-11-28T11:00:01+00:00"
    context = {key: value for key, value in response.items() if key != "daily"}
    context.update({
        "retrieved_at_utc": collected, "response_sha256": response_hash,
        "validation": validate_response(response, params),
    })
    point_key = digest({
        "label": point["location_label_raw"], "request_parameters": params,
    }).removeprefix("sha256:")
    payload = {
        "adapter_version": VERSION, "request_context": point,
        "response_context": context, "location_label_raw": point["location_label_raw"],
        "source_point_key": point_key, "source_array_index": 1,
        "source_api_day": {
            "date": "2020-01-02",
            **{field: response["daily"][field][1] for field in DAILY},
        },
        "geography_mapping_applied": False,
    }
    return {
        "source_id": "open_meteo", "record_type": RECORD_TYPE,
        "batch_id": "fixture_api_batch", "source_row_index": 1,
        "source_record_id": f"api:{point_key}:{response_hash}:1",
        "source_uri": point["request_url"], "source_collected_at_raw": collected,
        "source_file": "point_0001/response.json", "manifest_key": "fixture.json",
        "payload_json": canonical_json(payload), "payload_hash": payload_hash(payload),
    }


def update_payload(record, payload):
    record["payload_json"] = canonical_json(payload)
    record["payload_hash"] = payload_hash(payload)


def test_existing_schema_and_requested_coordinate_meaning_are_preserved():
    record = bronze_record()
    row = map_record(record, "fixture_build")
    ddl = (Path(__file__).resolve().parents[2] / (
        "infra/spark/sql/silver_weather_daily.sql"
    )).read_text(encoding="utf-8")
    columns = re.findall(
        r"^\s+(\w+) (?:STRING|BIGINT|DOUBLE|DATE|BOOLEAN|ARRAY)", ddl, re.M,
    )
    assert set(row) - set(columns) == {
        "source_file", "source_date_raw", "units_verified",
        "date_timezone_verified", "quality_codes",
    }
    assert len(columns) == 21 and set(columns) <= set(row)
    assert row["latitude"] == 10.0  # Requested point, not returned grid 10.25.
    assert row["longitude"] == 106.0
    assert row["source_point_sk"] == digest([
        "weather_source_point", "Fixture label", 10.0, 106.0,
    ])
    assert row["source_date"] == date(2020, 1, 2)
    assert row["temperature_2m_mean_source"] == 26
    assert row["rain_sum_source"] == 1.25
    assert row["temperature_unit"] == "°C" and row["rain_unit"] == "mm"
    assert row["units_verified"] and row["date_timezone_verified"]
    assert row["source_timezone"] == "Asia/Ho_Chi_Minh"
    assert row["source_uri"] == record["source_uri"]
    assert row["source_payload_hash"] == record["payload_hash"]
    assert row["source_collected_at_raw"] == record["source_collected_at_raw"]


def test_observation_identity_is_stable_across_builds():
    record = bronze_record()
    first, second = map_record(record, "one"), map_record(record, "two")
    assert first["observation_sk"] == second["observation_sk"]
    assert first["source_point_sk"] == second["source_point_sk"]
    assert second["silver_build_id"] == "two"


def test_csv_and_api_mappers_do_not_silently_accept_each_others_record_types():
    record = bronze_record()
    with pytest.raises(ValueError, match="record type"):
        map_csv(record, "fixture_build")
    record["record_type"] = "daily_weather_csv_v1"
    with pytest.raises(ValueError, match="record type"):
        map_record(record, "fixture_build")


def test_tampered_payload_hash_is_rejected():
    record = bronze_record()
    payload = json.loads(record["payload_json"])
    payload["source_api_day"]["rain_sum"] = 999
    record["payload_json"] = canonical_json(payload)
    with pytest.raises(ValueError, match="payload hash mismatch"):
        map_record(record, "fixture_build")


@pytest.mark.parametrize("field,value", [
    ("rain_sum", -1), ("rain_sum", None), ("rain_sum", True),
    ("temperature_2m_mean", "nan"), ("temperature_2m_min", 27),
])
def test_native_numeric_values_are_revalidated(field, value):
    record = bronze_record()
    payload = json.loads(record["payload_json"])
    payload["source_api_day"][field] = value
    update_payload(record, payload)
    with pytest.raises(ValueError):
        map_record(record, "fixture_build")


@pytest.mark.parametrize("section,key,value", [
    ("daily_units", "rain_sum", "inch"),
    (None, "timezone", "UTC"), (None, "utc_offset_seconds", 0),
    ("validation", "source_units_verified", False),
    (None, "retrieved_at_utc", None),
])
def test_response_metadata_must_support_verified_units_and_timezone(
    section, key, value,
):
    record = bronze_record()
    payload = json.loads(record["payload_json"])
    target = payload["response_context"]
    if section:
        target = target[section]
    target[key] = value
    update_payload(record, payload)
    with pytest.raises(ValueError):
        map_record(record, "fixture_build")


def test_duplicate_url_query_parameters_are_not_hidden_by_dict_conversion():
    record = bronze_record()
    payload = json.loads(record["payload_json"])
    payload["request_context"]["request_url"] += "&models=era5"
    record["source_uri"] = payload["request_context"]["request_url"]
    update_payload(record, payload)
    with pytest.raises(ValueError, match="request URL"):
        map_record(record, "fixture_build")


def test_source_day_must_match_array_index_and_request_period():
    record = bronze_record()
    payload = json.loads(record["payload_json"])
    payload["source_api_day"]["date"] = "2020-01-01"
    update_payload(record, payload)
    with pytest.raises(ValueError, match="date/array index"):
        map_record(record, "fixture_build")


def test_changed_source_locator_is_rejected():
    record = bronze_record()
    record["source_record_id"] += "0"
    with pytest.raises(ValueError, match="locator mismatch"):
        map_record(record, "fixture_build")
