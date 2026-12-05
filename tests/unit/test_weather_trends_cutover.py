"""Weather/Trends source selection and compatibility, with no external services."""

import subprocess
import sys
from datetime import date
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.routes.trends import router as trends_router
from travel_intelligence.api.routes.weather import router as weather_router
from travel_intelligence.api.weather_trends import (
    NAMESPACE,
    RELEASE_ID,
    SNAPSHOTS,
    TABLES,
    candidate_relation,
    initialize_backend,
    weather_month_key,
)

POINT = "sha256:" + "a" * 64
GROUP = "b" * 64


class Database:
    def __init__(self, rows=None, error=None, readiness=None):
        self.rows = rows or []
        self.error = error
        self.readiness = readiness
        self.calls = []

    def fetch_all(self, sql, parameters):
        self.calls.append((sql, parameters))
        if self.error:
            raise self.error
        if self.readiness is not None and "AS group_count" in sql:
            item = self.readiness.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        return self.rows


def client(database, backend="conformed_v2"):
    app = FastAPI()
    app.state.database = database
    app.state.weather_trends_backend = backend
    app.include_router(weather_router)
    app.include_router(trends_router)
    return TestClient(app)


def readiness_app(database, backend="conformed_v2"):
    return SimpleNamespace(
        state=SimpleNamespace(
            database=database,
            settings=SimpleNamespace(weather_trends_gold_backend=backend),
        )
    )


def healthy_readiness():
    return [
        [{"row_count": 5166, "unique_keys": 5166, "group_count": 63}],
        [{"row_count": 5248, "unique_keys": 5248, "group_count": 64}],
    ]


@pytest.mark.parametrize("kind", ["weather", "trends"])
def test_every_candidate_relation_uses_pinned_snapshot_and_same_release(kind):
    sql, parameters = candidate_relation(kind)
    expected = []
    for table in TABLES[kind]:
        assert f"{NAMESPACE}.{table} FOR VERSION AS OF ?" in sql
        expected.append(SNAPSHOTS[table])
        if table != "dim_date":
            expected.append(RELEASE_ID)
    assert parameters == expected
    assert sql.count("WHERE release_id = ?") == len(TABLES[kind]) - 1
    assert "period_start_date_sk = d.date_sk" in sql
    assert "dim_month" not in sql and "gold_v2." not in sql
    assert "SUM(" not in sql.upper() and "LOWER(" not in sql.upper()


def test_weather_preserves_source_id_month_key_zero_rain_and_bound_year():
    database = Database(
        [
            {
                "source_point_sk": POINT,
                "period_start": date(2020, 1, 1),
                "weather_month_sk": "new-internal-key",
                "temperature_mean_c": 20.0,
                "rain_sum_mm": 0.0,
            }
        ]
    )
    response = client(database).get(
        "/api/v1/weather/monthly", params={"source_point_sk": POINT, "year": 2020}
    )
    assert response.status_code == 200
    payload = response.json()
    row = payload["items"][0]
    assert row["source_point_sk"] == POINT
    assert row["weather_month_sk"] == weather_month_key(POINT, "2020-01-01")
    assert row["period_start"] == "2020-01-01" and row["rain_sum_mm"] == 0.0
    assert payload["gold_build_id"] == payload["gold_release_id"] == RELEASE_ID
    assert payload["gold_snapshot_id"] == str(SNAPSHOTS["fact_weather_monthly"])
    assert payload["serving_backend"] == "conformed_v2"
    assert payload["gold_namespace"] == NAMESPACE
    sql, parameters = database.calls[0]
    assert POINT not in sql
    assert parameters[-3:] == [POINT, "2020-01-01", "2021-01-01"]


def test_compatibility_month_key_matches_original_source_algorithm():
    from travel_intelligence.silver.weather import digest

    expected = digest(["weather_month_v1", POINT, "2020-01-01"])
    assert weather_month_key(POINT, date(2020, 1, 1)) == expected
    assert weather_month_key(POINT, "2020-01-01") == expected


def test_weather_point_list_keeps_all_points_without_geography_filter():
    database = Database(
        [
            {
                "source_point_sk": POINT,
                "location_label_raw": "Unresolved point",
                "latitude": 10.0,
                "longitude": 106.0,
                "years": [2026, 2020],
                "month_count": 82,
            }
        ]
    )
    response = client(database).get("/api/v1/weather/points")
    assert response.status_code == 200
    assert response.json()["items"][0]["years"] == [2020, 2026]
    sql = database.calls[0][0]
    assert "geography_mapping_status =" not in sql
    assert "source_point_id AS source_point_sk" in sql


def test_trends_preserves_group_and_raw_score_without_rebasing():
    database = Database(
        [
            {
                "period_start": date(2020, 1, 1),
                "interest_score": 0,
                "normalization_group": GROUP,
                "source_is_partial": None,
                "keyword": "du lịch Bình Dương",
            }
        ]
    )
    response = client(database).get(
        "/api/v1/trends/monthly", params={"normalization_group": GROUP}
    )
    payload = response.json()
    assert response.status_code == 200 and payload["point_count"] == 1
    assert payload["items"][0]["interest_score"] == 0
    assert payload["items"][0]["source_is_partial"] is None
    assert payload["items"][0]["keyword"] == "du lịch Bình Dương"
    assert payload["cross_keyword_comparison_allowed"] is False
    assert payload["gold_release_id"] == RELEASE_ID
    assert payload["gold_snapshot_id"] == str(SNAPSHOTS["fact_search_interest_monthly"])
    assert all(isinstance(v, str) for v in payload["gold_table_snapshots"].values())
    assert database.calls[0][1][-1] == GROUP
    assert GROUP not in database.calls[0][0]


def test_empty_trends_monthly_and_series_keep_existing_response_shape():
    api = client(Database())
    assert api.get("/api/v1/trends/series").json()["series_count"] == 0
    response = api.get("/api/v1/trends/monthly", params={"normalization_group": GROUP})
    assert response.json()["items"] == [] and response.json()["point_count"] == 0


def test_invalid_filters_do_not_reach_database():
    database = Database()
    api = client(database)
    for path, parameters in (
        ("weather/monthly", {"source_point_sk": "bad' OR 1=1"}),
        ("weather/monthly", {"source_point_sk": POINT, "year": 1800}),
        ("trends/monthly", {"normalization_group": "bad' OR 1=1"}),
    ):
        assert api.get(f"/api/v1/{path}", params=parameters).status_code == 422
    assert database.calls == []


@pytest.mark.parametrize("path", ["weather/points", "trends/series"])
def test_query_failure_is_503_and_does_not_switch_one_endpoint_alone(path):
    api = client(Database(error=GoldReadinessError("private details")))
    response = api.get(f"/api/v1/{path}")
    assert response.status_code == 503 and "private details" not in response.text
    assert api.app.state.weather_trends_backend == "conformed_v2"


def test_startup_selects_candidate_only_after_both_readiness_queries_pass():
    database = Database(readiness=healthy_readiness())
    app = readiness_app(database)
    initialize_backend(app)
    assert len(database.calls) == 2
    assert app.state.weather_trends_backend == "conformed_v2"
    assert app.state.weather_trends_fallback is False


@pytest.mark.parametrize(
    "failure",
    [
        [],
        [{"row_count": 5248, "unique_keys": 5000, "group_count": 64}],
        [{"row_count": 5248, "unique_keys": 5248, "group_count": 63}],
        GoldReadinessError("missing pinned snapshot"),
    ],
)
def test_second_source_failure_keeps_both_legacy_sources(failure):
    app = readiness_app(Database(readiness=[healthy_readiness()[0], failure]))
    initialize_backend(app)
    assert app.state.weather_trends_backend == "legacy"
    assert app.state.weather_trends_fallback is True


def test_explicit_rollback_does_not_probe_candidate():
    database = Database()
    app = readiness_app(database, "legacy")
    initialize_backend(app)
    assert app.state.weather_trends_backend == "legacy" and database.calls == []
    api = client(database, "legacy")
    payload = api.get("/api/v1/trends/series").json()
    assert payload["serving_backend"] == "legacy"
    assert "gold_release_id" not in payload
    assert "gold_v2.fact_search_interest_monthly" in database.calls[0][0]


@pytest.mark.parametrize("value", ["unknown", "conformed_v1", ""])
def test_settings_reject_unknown_backend(monkeypatch, value):
    monkeypatch.setenv("WEATHER_TRENDS_GOLD_BACKEND", value)
    with pytest.raises(ValueError, match="WEATHER_TRENDS_GOLD_BACKEND"):
        ApiSettings.from_env()


def test_application_startup_wires_selection_before_requests():
    from travel_intelligence.api.main import create_app

    database = Database(
        rows=[{"source_point_sk": POINT, "years": [2020], "month_count": 82}],
        readiness=healthy_readiness(),
    )
    settings = SimpleNamespace(
        weather_trends_gold_backend="conformed_v2",
        cors_origins=(),
        semantic_enabled=False,
    )
    app = create_app(settings=settings, database=database, semantic_service=object())
    with TestClient(app) as api:
        response = api.get("/api/v1/weather/points")
        assert response.json()["serving_backend"] == "conformed_v2"
    assert len(database.calls) == 3


def test_analytics_app_import_and_disabled_semantic_route_do_not_require_fcntl():
    # A fresh interpreter prevents another test's cached imports hiding the bug.
    # Block fcntl even on Linux, without mocking or disabling the real file lock.
    code = """
import importlib.abc
import sys
from types import SimpleNamespace

class WithoutFcntl(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'fcntl':
            raise ModuleNotFoundError('fcntl unavailable on this platform')

sys.meta_path.insert(0, WithoutFcntl())
from fastapi.testclient import TestClient
from travel_intelligence.api.main import create_app

class NoDatabaseCalls:
    def fetch_all(self, *args):
        raise AssertionError('Unexpected external database access')

settings = SimpleNamespace(
    weather_trends_gold_backend='legacy', cors_origins=(), semantic_enabled=False,
)
with TestClient(create_app(settings=settings, database=NoDatabaseCalls())) as api:
    assert api.get('/health').status_code == 200
    response = api.get('/api/v1/search/semantic', params={'q': 'travel'})
    assert response.status_code == 503, response.text
assert 'travel_intelligence.qdrant.generation' not in sys.modules
"""
    result = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
