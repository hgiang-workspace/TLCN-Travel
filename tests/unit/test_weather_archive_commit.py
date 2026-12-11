"""Validation around the consolidated, in-process Silver write path."""

import json
from datetime import datetime
from types import SimpleNamespace

import pytest

from scripts.silver.commit_weather import bronze_manifest_keys
from scripts.silver.load_google_trend import select_batches, select_daily_batches
from scripts.silver.load_google_trends_monthly import map_months
from scripts.silver.load_weather_daily import map_rows
from travel_intelligence.ingestion.adapters import payload_hash

from tests.unit.test_weather_archive_silver import bronze_record


def test_weather_duplicate_point_day_is_rejected_before_spark():
    record = bronze_record()
    with pytest.raises(ValueError, match="Duplicate weather source-point day"):
        map_rows([record, record], "fixture")


def test_foody_default_uses_full_snapshot_available_at_start():
    data = {
        "full.json": (2855, "2026-11-25T09:00:00+00:00"),
        "pilot.json": (1, "2026-11-26T09:00:00+00:00"),
        "next.json": (4000, "2026-11-28T09:00:00+00:00"),
    }
    store = SimpleNamespace(get=lambda key: json.dumps({
        "source_id": "foody", "record_type": "restaurant", "status": "success",
        "row_count": data[key][0], "ingested_at": data[key][1],
    }))
    objects = [SimpleNamespace(object_name=key) for key in data]

    keys = bronze_manifest_keys(
        store, objects, "foody", ("restaurant",),
        datetime.fromisoformat("2026-11-27T00:00:00+07:00"), "largest",
    )

    assert keys == ["full.json"]


def trends_records(days):
    query = {
        "geo_id": "ha-noi", "geo_name": "Hà Nội", "keyword": "du lịch Hà Nội",
        "search_geo": "VN", "category": 0, "timezone_minutes": 420,
        "start": "2020-01-01", "end": "2020-12-31", "property": "",
        "client": "pytrends", "language": "vi-VN",
    }
    rows = []
    for index, day in enumerate(days):
        point = {"time": str(int(datetime.fromisoformat(day + "T00:00:00+00:00").timestamp())),
                 "value": [index]}
        payload = {
            **query, "timeline_point": point,
            "normalization_scope": "single_keyword_full_requested_window",
        }
        rows.append({
            "record_type": "interest_over_time", "source_row_index": index,
            "manifest_key": "capture.json", "payload_json": json.dumps(payload),
            "payload_hash": payload_hash(payload),
            "source_collected_at_raw": "2021-01-01T00:00:00+00:00",
        })
    return rows


def test_daily_trends_requires_daily_observations():
    monthly = SimpleNamespace(manifest_key="monthly.json")
    daily = SimpleNamespace(manifest_key="daily.json")
    records = {
        monthly.manifest_key: trends_records(["2020-01-01", "2020-02-01"]),
        daily.manifest_key: trends_records(["2020-01-01", "2020-01-02"]),
    }
    reader = SimpleNamespace(records=lambda pins: records[pins[0].manifest_key])
    pins, rows = select_daily_batches(reader, (monthly, daily), explicit=False)
    assert pins == (daily,)
    assert len(list(rows)) == 2
    with pytest.raises(ValueError, match="Missing daily"):
        select_daily_batches(reader, (monthly,), explicit=False)
    with pytest.raises(ValueError, match="Expected daily"):
        select_daily_batches(reader, (monthly,), explicit=True)


def test_monthly_trends_preserve_source_scores_and_ignore_daily_series():
    monthly = SimpleNamespace(manifest_key="monthly.json")
    daily = SimpleNamespace(manifest_key="daily.json")
    records = {
        monthly.manifest_key: trends_records(["2020-11-01", "2020-12-01"]),
        daily.manifest_key: trends_records(["2020-12-01", "2020-12-02"]),
    }
    for row in records[monthly.manifest_key]:
        row["source_collected_at_raw"] = "2020-12-25T00:00:00+00:00"
    reader = SimpleNamespace(records=lambda pins: records[pins[0].manifest_key])

    pins, rows = select_batches(reader, (monthly, daily), explicit=False, grain="monthly")
    months = map_months(rows, "fixture")

    assert pins == (monthly,)
    assert [row["period_start"].isoformat() for row in months] == ["2020-11-01", "2020-12-01"]
    assert [row["interest_score"] for row in months] == [0, 1]
    assert [row["period_open_at_collection"] for row in months] == [False, True]
    assert len(months[0]["normalization_group"]) == 64
    assert "observation_date" not in months[0]
