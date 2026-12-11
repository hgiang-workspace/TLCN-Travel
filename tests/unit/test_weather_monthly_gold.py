"""Monthly weather correctness using synthetic daily rows; no Spark or network."""

import calendar
import random
import re
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import urlencode

import pytest

from travel_intelligence.gold.weather_monthly import aggregate_months
from travel_intelligence.ingestion.open_meteo_capture import FIXED_PARAMETERS
from travel_intelligence.ingestion.open_meteo_request import ENDPOINT
from travel_intelligence.silver.weather import digest

SNAPSHOT = "6872609157556404670"


def daily_fixture(start=date(2020, 2, 1), end=date(2020, 2, 29)):
    point = digest(["weather_source_point", "Fixture point", 10.0, 106.0])
    params = {
        "latitude": "10.0", "longitude": "106.0",
        "start_date": start.isoformat(), "end_date": end.isoformat(),
        **FIXED_PARAMETERS,
    }
    return [{
        "observation_sk": f"observation:{i}", "source_point_sk": point,
        "silver_build_id": "fixture_silver", "source_date": start + timedelta(days=i),
        "source_date_raw": (start + timedelta(days=i)).isoformat(),
        "location_label_raw": "Fixture point", "latitude": 10.0, "longitude": 106.0,
        "source_timezone": "Asia/Ho_Chi_Minh", "units_verified": True,
        "date_timezone_verified": True, "temperature_unit": "°C", "rain_unit": "mm",
        "source_uri": ENDPOINT + "?" + urlencode(params),
        "source_collected_at_raw": "2026-11-28T11:00:01+00:00",
        "bronze_manifest_key": "bronze/_manifests/open_meteo/fixture.json",
        "quality_codes": [], "temperature_2m_min_source": 10.0,
        "temperature_2m_mean_source": 20.0 + i / 10,
        "temperature_2m_max_source": 40.0, "rain_sum_source": 1.5,
    } for i in range((end - start).days + 1)]


def aggregate(rows, build="fixture_gold"):
    return aggregate_months(rows, build, "fixture_silver", SNAPSHOT)


def test_leap_month_uses_daily_means_and_rain_sum_with_complete_day_counts():
    rows, summary = aggregate(daily_fixture())
    assert len(rows) == 1
    row = rows[0]
    assert row["period_start"] == date(2020, 2, 1)
    assert row["expected_days"] == row["available_days"] == 29
    assert row["valid_temperature_days"] == row["valid_rain_days"] == 29
    assert row["temperature_mean_c"] == 21.4
    assert row["rain_sum_mm"] == 43.5
    assert row["month_complete"] is True
    assert row["silver_snapshot_id"] == SNAPSHOT
    assert type(row["silver_snapshot_id"]) is str
    assert summary["represented_daily_rows"] == summary["silver_rows"] == 29
    assert summary["excluded_month_count"] == 0


def test_missing_day_is_not_filled_or_scaled_up_to_complete_month():
    daily = daily_fixture()
    daily.pop(5)
    rows, summary = aggregate(daily)
    assert rows == []
    assert summary["excluded_daily_rows"] == 28
    assert summary["excluded_months"][0]["expected_days"] == 29
    assert summary["excluded_months"][0]["available_days"] == 28


def test_current_silver_schema_preserves_monthly_results():
    daily = daily_fixture()
    expected = aggregate(daily)
    for row in daily:
        for key in ("source_date_raw", "units_verified", "date_timezone_verified", "quality_codes"):
            row.pop(key)
    assert aggregate(daily) == expected
    daily[0]["rain_unit"] = None
    with pytest.raises(ValueError, match="verified native API"):
        aggregate(daily)


def test_entire_missing_month_is_reported_from_native_request_range():
    daily = daily_fixture(date(2020, 2, 1), date(2020, 3, 31))
    daily = [row for row in daily if row["source_date"].month == 3]
    rows, summary = aggregate(daily)
    assert len(rows) == 1
    assert rows[0]["period_start"] == date(2020, 3, 1)
    assert summary["candidate_months"] == 2
    assert summary["excluded_months"][0]["available_days"] == 0


def test_partial_edge_month_is_not_published_as_full_calendar_month():
    rows, summary = aggregate(daily_fixture(date(2020, 2, 10), date(2020, 2, 29)))
    assert rows == []
    assert summary["excluded_month_count"] == 1
    assert summary["excluded_months"][0]["available_days"] == 20


@pytest.mark.parametrize("field,value,valid_field", [
    ("temperature_2m_mean_source", None, "valid_temperature_days"),
    ("temperature_2m_mean_source", float("nan"), "valid_temperature_days"),
    ("temperature_2m_min_source", 39.0, "valid_temperature_days"),
    ("rain_sum_source", -1.0, "valid_rain_days"),
    ("rain_sum_source", None, "valid_rain_days"),
])
def test_invalid_daily_values_exclude_month_with_explicit_coverage(
    field, value, valid_field,
):
    daily = daily_fixture()
    daily[0][field] = value
    rows, summary = aggregate(daily)
    assert rows == []
    assert summary["excluded_months"][0][valid_field] == 28


@pytest.mark.parametrize("field", ["units_verified", "date_timezone_verified"])
def test_unverified_source_metadata_blocks_gold(field):
    daily = daily_fixture()
    daily[0][field] = False
    with pytest.raises(ValueError, match="verified native API"):
        aggregate(daily)


def test_mixed_silver_builds_and_duplicate_days_cannot_inflate_statistics():
    daily = daily_fixture()
    daily[0]["silver_build_id"] = "old_csv_build"
    with pytest.raises(ValueError, match="mixes Silver builds"):
        aggregate(daily)
    daily = daily_fixture()
    with pytest.raises(ValueError, match="Duplicate weather"):
        aggregate(daily + [dict(daily[0], observation_sk="another_observation")])


def test_point_coordinate_or_lineage_changes_do_not_silently_split_a_series():
    daily = daily_fixture()
    daily[5]["latitude"] = 11.0
    with pytest.raises(ValueError, match="metadata changes"):
        aggregate(daily)


def test_statistics_are_repeatable_when_spark_returns_days_in_another_order():
    daily = daily_fixture()
    expected, _ = aggregate(daily)
    random.Random(17).shuffle(daily)
    actual, _ = aggregate(daily)
    assert actual == expected
    rebuilt, _ = aggregate(daily, build="next_gold")
    assert rebuilt[0]["weather_month_sk"] == expected[0]["weather_month_sk"]


def test_gold_fields_match_the_new_ddl_and_do_not_reinterpret_requested_point():
    rows, _ = aggregate(daily_fixture())
    ddl = (Path(__file__).resolve().parents[2] / (
        "infra/spark/sql/gold_v2_weather.sql"
    )).read_text(encoding="utf-8")
    fields = re.findall(
        r"^\s+(\w+) (?:STRING|DOUBLE|INT|BOOLEAN|DATE)", ddl, re.M,
    )
    assert set(rows[0]) == set(fields)
    assert rows[0]["latitude"] == 10.0
    assert rows[0]["location_label_raw"] == "Fixture point"
    assert rows[0]["expected_days"] == calendar.monthrange(2020, 2)[1]
