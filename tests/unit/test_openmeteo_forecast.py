import json
from datetime import UTC, date, datetime
from types import SimpleNamespace

import pytest

from travel_intelligence.ingestion import openmeteo_forecast as forecast

DAY = date(2026, 12, 31)
MIDNIGHT_UTC = datetime(2026, 12, 30, 17, tzinfo=UTC)
FETCHED_AT = datetime(2026, 12, 31, 2, 30, tzinfo=UTC)
CITY = {"city_id": "example", "latitude": 21.0, "longitude": 105.0}


def forecast_block(step, count, fields, *, start=MIDNIGHT_UTC):
    def values_for(kind, altitude, aggregation):
        return SimpleNamespace(
            Variable=lambda: kind,
            Altitude=lambda: altitude,
            Aggregation=lambda: aggregation,
            ValuesLength=lambda: count,
            Values=lambda index: float("nan") if index == 0 else index,
        )

    variables = [values_for(*field) for field in fields.values()]
    return SimpleNamespace(
        Interval=lambda: step,
        Time=lambda: int(start.timestamp()),
        TimeEnd=lambda: int(start.timestamp()) + step * count,
        Variables=variables.__getitem__,
        VariablesLength=lambda: len(variables),
    )


def test_read_cities_uses_read_only_query_and_filters_by_id(monkeypatch):
    def run(command, **kwargs):
        assert "postgres" in command
        assert "BEGIN READ ONLY;" in kwargs["input"]
        assert "FROM weather_streaming.cities" in kwargs["input"]
        return SimpleNamespace(stdout=json.dumps([CITY, {**CITY, "city_id": "other"}]))

    monkeypatch.setattr(forecast.subprocess, "run", run)
    assert forecast.read_cities("example") == [CITY]
    with pytest.raises(ValueError, match="missing"):
        forecast.read_cities("unknown")


def test_combined_request_uses_only_approved_metrics():
    params = forecast.forecast_params(CITY, DAY)
    assert params["start_date"] == "2026-12-31"
    assert params["end_date"] == "2027-01-07"
    assert params["timezone"] == "Asia/Ho_Chi_Minh"
    assert params["hourly"] == ["temperature_2m", "rain"]
    assert params["daily"] == [
        "temperature_2m_max",
        "temperature_2m_min",
        "rain_sum",
        "wind_speed_10m_max",
    ]


def test_hourly_keeps_24_local_hours_and_serializes_utc_and_null():
    fields = {"temperature_2m": (1, 2, None), "rain": (2, 0, None)}
    rows = forecast.forecast_rows(
        forecast_block(3600, 192, fields),
        fields,
        city_id="example",
        day=DAY,
        fetched_at=FETCHED_AT,
        hourly=True,
    )

    assert len(rows) == 24
    assert rows[0] == {
        "city_id": "example",
        "forecast_time": "2026-12-30T17:00:00Z",
        "fetched_at": "2026-12-31T02:30:00Z",
        "temperature_2m": None,
        "rain": None,
    }
    assert rows[-1]["forecast_time"] == "2026-12-31T16:00:00Z"
    assert rows[-1]["rain"] == 23.0
    json.dumps(rows, allow_nan=False)


def test_daily_keeps_next_seven_vietnam_dates():
    fields = {"wind_speed_10m_max": (3, 10, 1)}
    rows = forecast.forecast_rows(
        forecast_block(86400, 8, fields),
        fields,
        city_id="example",
        day=DAY,
        fetched_at=FETCHED_AT,
        hourly=False,
    )

    assert [row["forecast_date"] for row in rows] == [
        f"2027-01-0{i}" for i in range(1, 8)
    ]
    assert rows[0]["wind_speed_10m_max"] == 1.0


def test_missing_interval_and_wrong_altitude_fail_before_emitting_rows():
    fields = {"wind_speed_10m_max": (3, 10, 1)}
    metadata = dict(city_id="example", day=DAY, fetched_at=FETCHED_AT, hourly=False)
    with pytest.raises(ValueError, match="Incomplete forecast window"):
        forecast.forecast_rows(forecast_block(86400, 7, fields), fields, **metadata)
    wrong_altitude = {"wind_speed_10m_max": (3, 80, 1)}
    with pytest.raises(ValueError, match="Invalid forecast series wind_speed_10m_max"):
        forecast.forecast_rows(
            forecast_block(86400, 8, wrong_altitude), fields, **metadata
        )
