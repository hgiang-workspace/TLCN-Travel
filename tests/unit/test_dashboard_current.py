"""Small correctness checks for monthly coverage and the existing API contract."""

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi import FastAPI

from travel_intelligence.api.routes.business_analytics import calendar_rows, router
from travel_intelligence.api.routes.foody import router as foody_router
from travel_intelligence.gold.dashboard_current import monthly_rows

AS_OF = datetime(2024, 3, 10, tzinfo=timezone.utc)
PROVINCES = {"test": {"name": "Test province"}}


def weather_days():
    return [
        {
            "province_id": "test",
            "destination_id": None,
            "observation_date": date(2024, 2, 1) + timedelta(days=i),
            "latitude": 10.0,
            "longitude": 106.0,
            "temperature_min_c": 20.0,
            "temperature_mean_c": 25.0,
            "temperature_max_c": 30.0,
            "rain_sum_mm": 1.5,
        }
        for i in range(29)
    ]


def test_leap_month_measures_and_incomplete_month_exclusion():
    rows, quality = monthly_rows("weather", weather_days(), PROVINCES, as_of=AS_OF)
    assert len(rows) == 1 and quality == {}
    assert rows[0]["temperature_mean_c"] == 25.0
    assert rows[0]["rain_sum_mm"] == 43.5
    assert rows[0]["available_days"] == 29
    assert monthly_rows("weather", weather_days()[:-1], PROVINCES, as_of=AS_OF) == (
        [],
        {"incomplete_months": 1},
    )
    with pytest.raises(ValueError, match="duplicate"):
        monthly_rows(
            "weather", weather_days() + weather_days()[:1], PROVINCES, as_of=AS_OF
        )


def test_trends_month_never_mixes_request_normalization_windows():
    rows, contexts = [], {}
    for i, day in enumerate(weather_days()):
        row = {k: day[k] for k in ("province_id", "destination_id", "observation_date")}
        row.update(
            keyword="du lịch test",
            search_geo="VN",
            interest_score=40,
            source_is_partial=False,
        )
        rows.append(row)
        contexts[("test", row["keyword"], "VN", row["observation_date"])] = {
            "normalization_group": "a" * 64 if i < 15 else "b" * 64,
            "request_start": date(2024, 1, 1),
            "request_end": date(2024, 2, 29),
        }
    assert monthly_rows("trends", rows, PROVINCES, as_of=AS_OF, contexts=contexts) == (
        [],
        {"incomplete_months": 2},
    )
    for value in contexts.values():
        value["normalization_group"] = "a" * 64
    monthly, _ = monthly_rows("trends", rows, PROVINCES, as_of=AS_OF, contexts=contexts)
    assert monthly[0]["interest_score"] == 40


def test_overlapping_events_do_not_duplicate_monthly_metrics_or_fill_missing_weather():
    events = [
        {"event_sk": key, "start_date": "2024-02-01", "end_date": "2024-02-10"}
        for key in ("one", "two")
    ]
    rows = calendar_rows(
        [{"period_start": "2024-02-01", "interest_score": 0}], [], events
    )
    assert len(rows) == 1 and rows[0]["interest_score"] == 0
    assert rows[0]["event_count"] == 2
    assert rows[0]["rain_sum_mm"] is None and not rows[0]["has_weather_observation"]


def test_api_current_fact_preserves_foody_contract_and_binds_snapshot():
    from fastapi.testclient import TestClient

    class Database:
        def fetch_all(self, sql, parameters=()):
            if "$refs" in sql:
                return [{"snapshot_id": 123}]
            if "$snapshots" in sql:
                import json

                return [
                    {
                        "summary": {
                            "gold.input-version": "sha256:" + "a" * 64,
                            "gold.input-pins": json.dumps(
                                {"boundary_sha256": "b" * 64}
                            ),
                        }
                    }
                ]
            assert "fact_foody_map_place_current FOR VERSION AS OF ?" in sql
            assert parameters == [123, "sha256:" + "a" * 64]
            return [
                {
                    "observation_sk": "one",
                    "province_id": "test",
                    "province_name": "Test",
                    "region_id": "north",
                    "region_name": "North",
                    "name": None,
                    "rating_source": 8.0,
                    "rating_valid": True,
                    "price_min_source": None,
                    "price_max_source": None,
                    "price_valid": False,
                    "location_status": "missing_or_invalid_coordinates",
                    "boundary_sha256": "b" * 64,
                }
            ]

    app = FastAPI()
    app.state.database = Database()
    app.state.settings = SimpleNamespace(dashboard_current_sources=("foody",))
    app.include_router(foody_router)
    result = TestClient(app).get("/api/v1/foody/map")
    assert result.status_code == 200
    assert result.json()["totals"]["place_count"] == 1
    assert result.json()["places"][0]["name"] is None


def test_business_routes_registered_and_user_parameters_validated():
    from fastapi.testclient import TestClient

    app = FastAPI()
    app.include_router(router)
    paths = app.openapi()["paths"]
    assert set(paths) == {
        "/api/v1/analytics/events",
        "/api/v1/analytics/search-monthly",
        "/api/v1/analytics/weather-events",
    }
    client = TestClient(app)
    assert (
        client.get(
            "/api/v1/analytics/weather-events",
            params={"source_point_sk": "bad", "geo_id": "one"},
        ).status_code
        == 422
    )
    assert (
        client.get(
            "/api/v1/analytics/search-monthly", params={"normalization_group": "bad'"}
        ).status_code
        == 422
    )


def test_dagster_current_registry_and_default_gold_config(monkeypatch):
    dg = pytest.importorskip("dagster")
    from orchestration.dagster.dashboard_current_assets import KEYS
    from orchestration.dagster.definitions import defs
    from orchestration.dagster.resources import ObservationResource
    from travel_intelligence.gold.dashboard_current import SOURCES

    # Discovering an already-created current table must not register it twice.
    tables = tuple(("gold_v2", k.path[-1]) for k in KEYS.values())
    monkeypatch.setattr(ObservationResource, "discover_tables", lambda _: tables)
    definitions = defs()
    dg.Definitions.validate_loadable(definitions)
    graph = definitions.resolve_asset_graph()
    for kind, key in KEYS.items():
        parent = dg.AssetKey(["iceberg", "silver_v2", SOURCES[kind]])
        assert parent in graph.get(key).parent_keys
    job = definitions.resolve_job_def("build_dashboard_current")
    assert job.asset_layer.executable_asset_keys == set(KEYS.values())
    dg.validate_run_config(job, {})
    pipeline = definitions.resolve_job_def("dashboard_current_pipeline")
    assert set(KEYS.values()) <= pipeline.asset_layer.executable_asset_keys
    assert dg.AssetKey("bronze_ingestion") in pipeline.asset_layer.executable_asset_keys
