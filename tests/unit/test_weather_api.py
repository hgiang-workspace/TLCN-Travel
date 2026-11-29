"""Pinned weather API contract with a synthetic database; no Trino calls."""

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.routes.weather import router

BUILD_ID = "sha256:" + "b" * 64
SNAPSHOT_ID = 1696983231608823556

POINT = "sha256:" + "a" * 64


@pytest.fixture(autouse=True)
def gold_pin(monkeypatch):
    monkeypatch.setenv("WEATHER_GOLD_BUILD_ID", BUILD_ID)
    monkeypatch.setenv("WEATHER_GOLD_SNAPSHOT_ID", str(SNAPSHOT_ID))


def make_client(database):
    app = FastAPI()
    app.state.database = database
    app.include_router(router)
    return TestClient(app)


class Database:
    def __init__(self, rows=None, error=None):
        self.rows = rows or []
        self.error = error
        self.calls = []

    def fetch_all(self, sql, parameters):
        self.calls.append((sql, parameters))
        assert "FOR VERSION AS OF ?" in sql
        assert "WHERE gold_build_id = ?" in sql
        assert parameters[:2] == [SNAPSHOT_ID, BUILD_ID]
        if self.error:
            raise self.error
        return self.rows


def test_points_use_verified_pins_and_return_exact_snapshot_as_string():
    database = Database([{
        "source_point_sk": POINT, "location_label_raw": "Fixture label",
        "latitude": 10.0, "longitude": 106.0, "month_count": 82,
        "first_month": "2020-01-01", "last_month": "2026-10-01",
        "years": [2026, 2020, 2025],
    }])
    response = make_client(database).get("/api/v1/weather/points")
    assert response.status_code == 200
    payload = response.json()
    assert payload["source_point_count"] == 1
    assert payload["gold_snapshot_id"] == "1696983231608823556"
    assert payload["gold_build_id"] == BUILD_ID
    assert payload["items"][0]["years"] == [2020, 2025, 2026]
    assert payload["coordinate_basis"] == "requested_source_point"
    assert payload["incomplete_months_excluded"] is True


def test_point_and_year_filters_are_bound_parameters():
    database = Database([{
        "period_start": "2025-01-01", "temperature_mean_c": 20.5,
        "rain_sum_mm": 0.0,
    }])
    response = make_client(database).get(
        "/api/v1/weather/monthly", params={"source_point_sk": POINT, "year": 2025},
    )
    assert response.status_code == 200
    assert response.json()["items"][0]["rain_sum_mm"] == 0.0
    sql, params = database.calls[0]
    assert "source_point_sk = ?" in sql and "CAST(? AS DATE)" in sql
    assert params == [SNAPSHOT_ID, BUILD_ID, POINT, "2025-01-01", "2026-01-01"]
    assert POINT not in sql


def test_without_year_returns_the_pinned_point_series():
    database = Database()
    result = make_client(database).get(
        "/api/v1/weather/monthly", params={"source_point_sk": POINT},
    )
    assert result.status_code == 200
    assert result.json()["point_count"] == 0
    assert result.json()["items"] == []
    assert database.calls[0][1] == [SNAPSHOT_ID, BUILD_ID, POINT]


def test_invalid_point_or_year_is_rejected_before_querying():
    database = Database()
    client = make_client(database)
    for params in (
        {"source_point_sk": "bad' OR 1=1"},
        {"source_point_sk": POINT, "year": 1800},
        {"source_point_sk": POINT, "year": "invalid"},
    ):
        assert client.get("/api/v1/weather/monthly", params=params).status_code == 422
    assert database.calls == []


def test_unavailable_or_empty_release_is_not_presented_as_zero_weather():
    database = Database(error=GoldReadinessError("internal database details"))
    response = make_client(database).get("/api/v1/weather/points")
    assert response.status_code == 503
    assert "internal database details" not in response.text
    assert make_client(Database()).get("/api/v1/weather/points").status_code == 503


def test_missing_release_never_queries_trino(monkeypatch):
    monkeypatch.delenv("WEATHER_GOLD_BUILD_ID")
    database = Database()
    assert make_client(database).get("/api/v1/weather/points").status_code == 503
    assert database.calls == []
