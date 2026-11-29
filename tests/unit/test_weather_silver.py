"""Synthetic source records for weather Silver mapping and provenance checks."""

import json
from datetime import date

import pytest

from travel_intelligence.ingestion.tripadvisor import canonical_json, payload_hash
from travel_intelligence.ingestion.weather import RECORD_TYPE, SOURCE_ID, VERSION
from travel_intelligence.silver.weather import QUALITY_CODES, map_record


def bronze_record():
    payload = {
        "adapter_version": VERSION, "provider_basis": "owner_statement",
        "source_csv_sha256": "a" * 64, "source_csv_row_number": 2,
        "source_csv_row": {
            "date": "2026-11-25", "province": "Fixture location",
            "latitude": "10.0", "longitude": "106.0",
            "temperature_2m_min": "21.00", "temperature_2m_mean": "26.00",
            "temperature_2m_max": "31.00", "rain_sum": "07.20",
        },
        "request_context": {
            "endpoint": None, "model": None, "timezone": None,
            "temperature_unit": None, "rain_unit": None, "collected_at": None,
        },
        "quality_codes": list(QUALITY_CODES),
    }
    return {
        "source_id": SOURCE_ID, "record_type": RECORD_TYPE,
        "batch_id": "fixture_batch", "source_row_index": 0,
        "source_record_id": f"csv:{'a' * 64}:2", "source_file": "fixture.csv",
        "source_uri": None, "source_collected_at_raw": None,
        "manifest_key": "fixture_manifest.json",
        "payload_json": canonical_json(payload), "payload_hash": payload_hash(payload),
    }


def update_payload(record, payload):
    record["payload_json"] = canonical_json(payload)
    record["payload_hash"] = payload_hash(payload)


def test_preserves_source_day_and_numeric_values_without_assigning_units():
    record = bronze_record()
    mapped = map_record(record, "fixture_build")
    assert mapped["source_date"] == date(2026, 11, 25)
    assert mapped["source_date_raw"] == "2026-11-25"
    assert mapped["temperature_2m_mean_source"] == 26.0
    assert mapped["rain_sum_source"] == 7.2
    assert mapped["temperature_unit"] is None
    assert mapped["rain_unit"] is None
    assert mapped["source_timezone"] is None
    assert mapped["source_collected_at_raw"] is None
    assert mapped["source_uri"] is None
    assert mapped["units_verified"] is False
    assert mapped["date_timezone_verified"] is False
    assert mapped["quality_codes"] == list(QUALITY_CODES)
    assert mapped["source_payload_hash"] == record["payload_hash"]


def test_source_identity_is_stable_across_builds_and_distinct_per_record():
    record = bronze_record()
    first = map_record(record, "build_one")
    second = map_record(record, "build_two")
    assert first["observation_sk"] == second["observation_sk"]
    assert first["source_point_sk"] == second["source_point_sk"]
    assert second["silver_build_id"] == "build_two"
    record["source_row_index"] = 1
    third = map_record(record, "build_two")
    assert first["observation_sk"] != third["observation_sk"]
    assert first["source_point_sk"] == third["source_point_sk"]


def test_rejects_tampered_payload_even_when_provided_hash_is_unchanged():
    record = bronze_record()
    payload = json.loads(record["payload_json"])
    payload["source_csv_row"]["rain_sum"] = "999"
    record["payload_json"] = canonical_json(payload)
    with pytest.raises(ValueError, match="payload hash mismatch"):
        map_record(record, "fixture_build")


@pytest.mark.parametrize("field,value", [
    ("latitude", "91"), ("rain_sum", "-1"),
    ("temperature_2m_mean", "nan"), ("temperature_2m_min", "27"),
])
def test_rechecks_numeric_validity_from_pinned_payload(field, value):
    record = bronze_record()
    payload = json.loads(record["payload_json"])
    payload["source_csv_row"][field] = value
    update_payload(record, payload)
    with pytest.raises(ValueError):
        map_record(record, "fixture_build")


def test_does_not_accept_guessed_request_metadata_as_verified():
    record = bronze_record()
    payload = json.loads(record["payload_json"])
    payload["request_context"]["temperature_unit"] = "celsius"
    update_payload(record, payload)
    with pytest.raises(ValueError, match="unverified request context"):
        map_record(record, "fixture_build")
