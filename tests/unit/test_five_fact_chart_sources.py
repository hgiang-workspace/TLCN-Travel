"""Measurement origin, version pinning and whole-bundle startup rollback."""

import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.five_fact_charts import (
    FiveFactCharts,
    initialize_five_fact_charts,
)
from travel_intelligence.api.routes.transport import router


class Database:
    def __init__(self, rows=()):
        self.calls = []
        self.rows = list(rows)

    def fetch_all(self, sql, parameters):
        self.calls.append((sql, parameters))
        return self.rows


def source(db=None):
    return FiveFactCharts(
        db or Database(),
        ApiSettings.from_env(),
        "configs/serving/five_fact_charts.json",
    )


def test_invalid_namespace_and_inexact_snapshot_cannot_enter_sql(tmp_path):
    raw = json.loads(Path("configs/serving/five_fact_charts.json").read_text())
    target = tmp_path / "manifest.json"
    raw["namespace"] = "arbitrary.injected"
    target.write_text(json.dumps(raw))
    with pytest.raises(GoldReadinessError):
        FiveFactCharts(Database(), ApiSettings.from_env(), target)
    raw["namespace"] = "travel.gold_candidate_conformed_v5"
    raw["snapshots"]["dim_date"] = 123.5
    target.write_text(json.dumps(raw))
    with pytest.raises(GoldReadinessError):
        FiveFactCharts(Database(), ApiSettings.from_env(), target)


def test_transport_values_come_from_offer_fact_with_bound_release():
    db = Database([{"offer_sk": "fixture", "price_vnd": 100}])
    app = FastAPI()
    app.include_router(router)
    app.state.five_fact_charts = source(db)
    response = TestClient(app).get("/api/v1/transport/dashboard")
    assert response.status_code == 200
    body = response.json()
    assert body["primary_fact"] == "fact_transport_offer_snapshot"
    assert body["items"][0]["price_vnd"] == 100
    sql, params = db.calls[0]
    assert "FROM fact_transport_offer_snapshot f" in sql
    assert "gold_v2.fact_transport_offer" not in sql
    assert "LEFT JOIN dim_date" in sql
    assert params[1] == body["gold_build_id"]
    assert params[0] == int(body["gold_snapshot_id"])
    ref_sql, ref_params = db.calls[1]
    assert "route_screening_status = 'reference_fare'" in ref_sql
    assert ref_params[0] == int(body["transport_reference"]["snapshot_id"])
    assert ref_params[1] != params[1]
    assert body["reference_count"] == 1


def test_foody_context_does_not_supply_the_new_measurements():
    db = Database()
    charts = source(db)
    charts.foody_map("123", "context-build")
    sql, params = db.calls[-1]
    assert "f.rating AS rating_source" in sql
    assert "f.source_review_count AS review_count" in sql
    assert "f.coordinate_status AS location_status" in sql
    assert "f.source_observation_id = m.observation_sk" in sql
    assert params[-2:] == [123, "context-build"]
    charts.foody_price(456, "price-context")
    sql, params = db.calls[-1]
    assert "(f.price_min + f.price_max) / 2.0" in sql
    assert params[-2:] == [456, "price-context"]


def test_aspect_counts_use_fact_and_filter_values_are_not_sql():
    db = Database()
    charts = source(db)
    user_value = "place' OR true --"
    charts.aspects("d.geo_id = ?", [user_value])
    sql, params = db.calls[-1]
    assert "sum(f.aspect_review_count)" in sql
    assert "sum(f.total_mention_count)" in sql
    assert "sum(s.positive_review_count)" in sql
    assert "GROUP BY source_place_key, aspect_code" in sql
    assert user_value not in sql
    assert params[-1] == user_value


def test_mismatched_release_keeps_all_prior_adapters(monkeypatch):
    settings = replace(ApiSettings.from_env(), five_fact_charts_enabled=True)
    app = SimpleNamespace(
        state=SimpleNamespace(
            settings=settings,
            database=Database(),
            business_analytics=SimpleNamespace(
                release=SimpleNamespace(release_id="different-release")
            ),
        )
    )
    monkeypatch.setattr(
        FiveFactCharts,
        "verify",
        lambda self: pytest.fail("Mismatched release must fail before data checks"),
    )
    initialize_five_fact_charts(app)
    assert app.state.five_fact_charts is None
