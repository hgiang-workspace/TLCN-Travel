"""V5 source-group selection, API compatibility and pre-cutover value checks."""

import copy
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from scripts.gold.publish_simple_analytics import (
    EXPECTED,
    HEADER,
    reconciliation_sql,
    verify_reconciliation,
)
from travel_intelligence.api.analytics_service import BusinessAnalytics
from travel_intelligence.api.analytics_sources import relation
from travel_intelligence.api.business_analytics import initialize_analytics
from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.routes.analytics import router
from travel_intelligence.api.weather_trends import selected_relation, use_conformed
from travel_intelligence.common.analytics_release import (
    SCHEMA,
    V3_TABLES,
    release_from_manifest,
)

ROOT = Path(__file__).resolve().parents[2]


def helpers():
    spec = importlib.util.spec_from_file_location(
        "v5_analytics_fixture", ROOT / "tests/unit/test_business_analytics.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def manifest(version="v5"):
    return {
        "schema_version": SCHEMA,
        "namespace": "travel.gold_candidate_conformed_" + version,
        "release_id": "sha256:" + ("e" if version == "v5" else "c") * 64,
        "snapshots": {name: "9223372036854775807" for name in V3_TABLES},
    }


def test_v5_manifest_requires_complete_group_and_exact_int64_strings():
    release = release_from_manifest(manifest())
    assert release.backend == "conformed_v5"
    assert len(release.snapshots()) == 6
    assert release.metadata()["serving_backend"] == "conformed_v5"


@pytest.mark.parametrize("case", ["partial", "extra", "int", "overflow", "namespace"])
def test_bad_v5_manifest_is_rejected(case):
    raw = manifest()
    if case == "partial":
        raw["snapshots"].pop("dim_event")
    elif case == "extra":
        raw["snapshots"]["dim_aspect"] = "1"
    elif case == "int":
        raw["snapshots"]["dim_date"] = 9223372036854775807
    elif case == "overflow":
        raw["snapshots"]["dim_date"] = "9223372036854775808"
    else:
        raw["namespace"] += "; DROP TABLE x"
    with pytest.raises(ValueError):
        release_from_manifest(raw)


@pytest.mark.parametrize("kind", ["weather", "trends", "events"])
def test_v5_relations_pin_compact_tables_without_removed_dimensions(kind):
    release = release_from_manifest(manifest())
    sql, values = relation(kind, release)
    assert "gold_candidate_conformed_v5" in sql
    assert "gold_candidate_conformed_v3" not in sql
    assert all(
        n not in sql
        for n in ["dim_weather_point", "dim_trends_request", "fact_event_occurrence"]
    )
    assert values.count(9223372036854775807) == sql.count("FOR VERSION AS OF ?")
    assert values.count(release.release_id) == sql.count("WHERE release_id = ?")


def test_startup_selects_v5_weather_trends_and_events_as_one_group(tmp_path):
    db = helpers().Database()
    path = tmp_path / "release.json"
    path.write_text(json.dumps(manifest()), encoding="utf-8")
    app = SimpleNamespace(
        state=SimpleNamespace(
            database=db,
            weather_trends_backend="conformed_v2",
            settings=SimpleNamespace(
                business_analytics_enabled=True, analytics_release_file=str(path)
            ),
        )
    )
    initialize_analytics(app)
    assert app.state.weather_trends_backend == "conformed_v5"
    assert len(db.calls) == 3 and app.state.business_analytics_fallback is False
    assert all("gold_candidate_conformed_v5" in sql for sql, _ in db.calls)
    request = SimpleNamespace(app=app)
    assert use_conformed(request)
    assert "gold_candidate_conformed_v5" in selected_relation(request, "weather")[0]


def test_readiness_failure_never_selects_a_partial_v5_group(tmp_path):
    class NoV5(helpers().Database):
        def fetch_all(self, sql, parameters):
            if "gold_candidate_conformed_v5" in sql:
                self.calls.append((sql, parameters))
                raise GoldReadinessError("V5 unavailable")
            return super().fetch_all(sql, parameters)

    path = tmp_path / "release.json"
    path.write_text(json.dumps(manifest()), encoding="utf-8")
    app = SimpleNamespace(
        state=SimpleNamespace(
            database=NoV5(),
            weather_trends_backend="conformed_v2",
            settings=SimpleNamespace(
                business_analytics_enabled=True, analytics_release_file=str(path)
            ),
        )
    )
    initialize_analytics(app)
    assert app.state.business_analytics.release.backend == "conformed_v2"
    assert app.state.business_analytics_fallback is True


def test_v5_route_preserves_zero_missing_months_and_no_per_request_fallback():
    module = helpers()
    db = module.Database()
    app = FastAPI()
    app.state.business_analytics = BusinessAnalytics(
        db, release_from_manifest(manifest())
    )
    app.include_router(router)
    client = TestClient(app)
    response = client.get(
        "/api/v1/analytics/search-monthly",
        params={
            "normalization_group": module.GROUP,
            "event_padding": 3,
        },
    )
    assert response.status_code == 200
    payload = response.json()
    assert payload["serving_backend"] == "conformed_v5"
    assert payload["point_count"] == 8 and payload["event_count"] == 2
    assert (
        next(r for r in payload["items"] if r["month"] == "2025-05")["interest_score"]
        == 0
    )
    assert any(r["interest_score"] is None for r in payload["items"])
    db.failure = True
    assert client.get("/api/v1/analytics/events").status_code == 503
    assert all("gold_candidate_conformed_v2" not in sql for sql, _ in db.calls)


def test_reconcile_compares_full_rows_in_both_directions_and_duplicate_grains():
    sql = reconciliation_sql(manifest("v3"), manifest())
    assert sql.count(" AS dataset") == 3
    assert sql.count(" EXCEPT") == 6
    assert sql.count("count(DISTINCT") == 6
    assert "gold_candidate_conformed_v3" in sql and "gold_candidate_conformed_v5" in sql
    assert "?" not in sql
    assert "9223372036854775807" in sql


def comparison_fixture():
    previous, target = manifest("v3"), manifest()
    rows = [
        {
            "dataset": name,
            "previous_release_id": previous["release_id"],
            "candidate_release_id": target["release_id"],
            "previous_rows": str(count),
            "candidate_rows": str(count),
            **{key: "0" for key in HEADER[-4:]},
        }
        for name, count in EXPECTED.items()
    ]
    return rows, previous, target


def test_complete_equal_values_allow_pre_cutover_gate_only():
    result = verify_reconciliation(*comparison_fixture())
    assert result["status"] == "PASS"
    assert result["api_cutover_performed"] is False


@pytest.mark.parametrize(
    "field",
    [
        "previous_only_rows",
        "candidate_only_rows",
        "candidate_duplicate_keys",
        "candidate_release_id",
    ],
)
def test_reconcile_rejects_value_changes_duplicates_or_wrong_release(field):
    rows, previous, target = comparison_fixture()
    rows[0][field] = "1"
    with pytest.raises(ValueError):
        verify_reconciliation(rows, previous, target)


def test_cli_expected_release_guard_precedes_any_manifest_publication(monkeypatch):
    from scripts.gold import publish_simple_analytics

    monkeypatch.setattr(publish_simple_analytics, "candidate", lambda root: manifest())

    def unexpected_write(*args):
        raise AssertionError("Unexpected publication")

    monkeypatch.setattr(publish_simple_analytics, "atomic_text", unexpected_write)
    with pytest.raises(ValueError, match="Expected release"):
        publish_simple_analytics.main(["--expected-release-id", "sha256:" + "f" * 64])


def test_incomplete_reconciliation_cannot_be_accepted():
    rows, previous, target = comparison_fixture()
    with pytest.raises(ValueError, match="Incomplete"):
        verify_reconciliation(copy.deepcopy(rows[:-1]), previous, target)
