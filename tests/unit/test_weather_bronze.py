"""Small synthetic CSV fixtures for weather lineage and validation behavior."""

import csv
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from travel_intelligence.ingestion import weather


def write_fixture(path: Path, *, rain: str = "07.20", duplicate: bool = False):
    rows = [
        {
            "date": "2026-01-01", "province": "Fixture location",
            "latitude": "10.0", "longitude": "106.0",
            "temperature_2m_max": "30.00", "temperature_2m_min": "20.00",
            "temperature_2m_mean": "25.00", "rain_sum": "0.00",
        },
        {
            "date": "2026-01-01" if duplicate else "2026-01-02",
            "province": "Fixture location", "latitude": "10.0",
            "longitude": "106.0", "temperature_2m_max": "31.00",
            "temperature_2m_min": "21.00", "temperature_2m_mean": "26.00",
            "rain_sum": rain,
        },
    ]
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=weather.FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def test_preserves_raw_strings_unknown_metadata_and_repeatable_identity(tmp_path):
    path = tmp_path / "weather.csv"
    write_fixture(path)
    original = path.read_bytes()
    first = weather.adapt_weather(tmp_path)
    second = weather.adapt_weather(tmp_path)
    assert first.accepted_records == 2
    assert first.batch_id == second.batch_id
    assert [row.payload_hash for row in first.rows] == [
        row.payload_hash for row in second.rows
    ]
    assert [row.source_row_index for row in first.rows] == [0, 1]
    assert path.read_bytes() == original
    payload = json.loads(first.rows[1].payload_json)
    assert payload["source_csv_row"]["rain_sum"] == "07.20"
    assert payload["source_csv_row"]["temperature_2m_max"] == "31.00"
    assert all(value is None for value in payload["request_context"].values())
    assert first.rows[1].source_collected_at_raw is None
    assert first.rows[1].source_uri is None
    assert first.rows[1].source_record_id.startswith("csv:")
    assert "SOURCE_UNITS_UNVERIFIED" in payload["quality_codes"]
    assert first.inventory["complete_file_months"] == 0
    assert first.inventory["incomplete_file_months"] == 1


def test_changed_input_changes_batch_and_payload_identity(tmp_path):
    path = tmp_path / "weather.csv"
    write_fixture(path)
    first = weather.adapt_weather(tmp_path)
    write_fixture(path, rain="08.20")
    second = weather.adapt_weather(tmp_path)
    assert first.batch_id != second.batch_id
    assert first.input_sha256 != second.input_sha256
    assert first.rows[1].payload_hash != second.rows[1].payload_hash


@pytest.mark.parametrize("bad_rain", ["nan", "", "-1"])
def test_invalid_weather_values_are_not_silently_dropped(tmp_path, bad_rain):
    write_fixture(tmp_path / "weather.csv", rain=bad_rain)
    with pytest.raises(ValueError, match="Weather validation failed"):
        weather.adapt_weather(tmp_path)


def test_duplicate_location_dates_block_adaptation(tmp_path):
    write_fixture(tmp_path / "weather.csv", duplicate=True)
    with pytest.raises(ValueError, match="DUPLICATE_LOCATION_DATE"):
        weather.adapt_weather(tmp_path)


def test_change_between_inventory_and_adaptation_is_detected(tmp_path, monkeypatch):
    path = tmp_path / "weather.csv"
    write_fixture(path)
    inspect = weather.inspect_weather

    def inspect_then_change(directory):
        result = inspect(directory)
        write_fixture(path, rain="08.20")
        return result

    monkeypatch.setattr(weather, "inspect_weather", inspect_then_change)
    with pytest.raises(ValueError, match="changed after validation"):
        weather.adapt_weather(tmp_path)


def test_write_requires_matching_plan_before_creating_client(tmp_path, monkeypatch):
    # pytest's executable need not put the repository root on sys.path.
    script = (
        Path(__file__).resolve().parents[2]
        / "scripts" / "ingestion" / "weather_publish.py"
    )
    spec = importlib.util.spec_from_file_location("weather_publish_under_test", script)
    assert spec is not None and spec.loader is not None
    weather_publish = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(weather_publish)

    write_fixture(tmp_path / "weather.csv")

    def forbidden_client(*args, **kwargs):
        raise AssertionError("Must validate expected batch before creating MinIO")

    monkeypatch.setitem(sys.modules, "minio", SimpleNamespace(Minio=forbidden_client))
    monkeypatch.setattr(sys, "argv", [
        "weather_publish", "--input-dir", str(tmp_path),
        "--execute-writes", "--expected-batch-id", "b_wrong",
    ])
    with pytest.raises(ValueError, match="Batch ID differs from PLAN"):
        weather_publish.main()
