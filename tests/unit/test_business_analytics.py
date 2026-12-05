"""Business grains, release isolation and no score multiplication at serving."""

import copy
import hashlib
import json
from datetime import date
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from scripts.gold.publish_business_analytics import verify_evidence
from travel_intelligence.api.analytics_service import (
    BusinessAnalytics,
    attach_months,
    day,
    event_window,
    index_months,
)
from travel_intelligence.api.analytics_sources import relation
from travel_intelligence.api.business_analytics import initialize_analytics
from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.routes.analytics import router
from travel_intelligence.common.analytics_release import (
    COUNTS,
    SCHEMA,
    V2_PINS,
    V3_TABLES,
    known_v2_release,
    manifest_from_write,
    release_from_manifest,
)
from travel_intelligence.gold.conformed_business_queries import EXPECTED_QUERY_COUNTS
from travel_intelligence.gold.conformed_compact_contracts import REFERENCES

GROUP, POINT = "a" * 64, "sha256:" + "b" * 64


def event(key="one", start="2025-05-04", end="2025-06-03"):
    return {
        "event_sk": key,
        "event_occurrence_sk": "occ:" + key,
        "geo_id": "fixture",
        "event_name": key,
        "start_date": start,
        "end_date": end,
        "date_precision": "unverified",
        "source_url": None,
    }


def compact_manifest():
    return {
        "schema_version": SCHEMA,
        "namespace": "travel.gold_candidate_conformed_v3",
        "release_id": "sha256:" + "c" * 64,
        "snapshots": {name: "9223372036854775807" for name in V3_TABLES},
    }


class Database:
    def __init__(self, failure=False):
        self.calls = []
        self.failure = failure

    def fetch_all(self, sql, parameters):
        self.calls.append((sql, parameters))
        if self.failure:
            raise GoldReadinessError("Unavailable fixture")
        if "AS group_count" in sql:
            count, groups = (
                (5166, 63)
                if "f.weather_month_sk" in sql
                else ((5248, 64) if "f.interest_score" in sql else (57, 14))
            )
            return [{"row_count": count, "unique_keys": count, "group_count": groups}]
        if "f.interest_score" in sql:
            return [
                {
                    "period_start": date(2025, 5, 1),
                    "interest_score": 0,
                    "geo_id": "fixture",
                }
            ]
        if "f.weather_month_sk" in sql:
            return [
                {
                    "period_start": date(2025, 5, 1),
                    "rain_sum_mm": 0,
                    "temperature_mean_c": 25,
                }
            ]
        return [event(), event("two")]


def app_client(db):
    app = FastAPI()
    app.state.business_analytics = BusinessAnalytics(db, known_v2_release())
    app.include_router(router)
    return TestClient(app)


def test_overlapping_events_do_not_duplicate_score_or_sum_monthly_occurrences():
    period = date(2025, 5, 1)
    events = [event(), event("two")]
    items = attach_months(
        [period, date(2025, 6, 1)],
        {period: {"interest_score": 0}},
        {period: {"rain_sum_mm": 0, "temperature_mean_c": 25}},
        events,
    )
    assert len(items) == 2
    assert items[0]["interest_score"] == 0 and items[0]["rain_sum_mm"] == 0
    assert items[1]["interest_score"] is None
    assert [r["event_count"] for r in items] == [2, 2]
    assert items[1]["has_search_observation"] is False
    assert items[0]["events"][0]["date_precision"] == "unverified"


def test_padding_keeps_missing_months_without_filling_zero():
    periods = event_window([event()], 3)
    assert periods[0] == date(2025, 2, 1)
    assert periods[-1] == date(2025, 9, 1)
    assert len(periods) == 8
    assert all(
        r["rain_sum_mm"] is None for r in attach_months(periods, {}, {}, [event()])
    )


@pytest.mark.parametrize(
    "rows",
    [
        [{"period_start": "2025-05-02"}],
        [{"period_start": "2025-05-01"}, {"period_start": "2025-05-01"}],
    ],
)
def test_ambiguous_month_or_request_is_rejected(rows):
    with pytest.raises(GoldReadinessError, match="grain"):
        index_months(rows)


@pytest.mark.parametrize(
    "events",
    [
        [event(), event()],
        [event(start="2025-08-01", end="2025-05-01")],
    ],
)
def test_duplicate_or_reversed_occurrence_is_rejected(events):
    with pytest.raises(GoldReadinessError):
        attach_months([date(2025, 5, 1)], {}, {}, events)


def test_event_context_changes_do_not_rebase_source_score():
    service = BusinessAnalytics(Database(), known_v2_release())
    regular = service.search_monthly(GROUP, POINT)
    padded = service.search_monthly(GROUP, POINT, event_padding=3)
    assert regular["point_count"] == 1 and padded["point_count"] == 8
    assert padded["event_count"] == 2
    assert sum(r["has_search_observation"] for r in padded["items"]) == 1
    assert (
        next(r for r in padded["items"] if r["month"] == "2025-05")["interest_score"]
        == 0
    )
    assert regular["gold_release_id"] == padded["gold_release_id"]


@pytest.mark.parametrize("kind", ["trends", "weather", "events"])
def test_compact_relations_pin_every_source_to_one_release(kind):
    release = release_from_manifest(compact_manifest())
    sql, params = relation(kind, release)
    assert "gold_candidate_conformed_v2" not in sql
    assert "dim_trends_request" not in sql and "dim_weather_point" not in sql
    assert params.count(9223372036854775807) == sql.count("FOR VERSION AS OF ?")
    assert params.count(release.release_id) == sql.count("WHERE release_id = ?")
    assert "dim_month" not in sql and "SUM(" not in sql.upper()
    if kind == "events":
        assert "fact_event_occurrence" not in sql
        assert "e.event_sk AS event_occurrence_sk" in sql


def test_routes_bound_filters_and_never_fall_back_per_request():
    db = Database()
    client = app_client(db)
    response = client.get(
        "/api/v1/analytics/search-monthly",
        params={
            "normalization_group": GROUP,
            "source_point_sk": POINT,
        },
    )
    assert response.status_code == 200
    assert response.json()["items"][0]["interest_score"] == 0
    assert any(GROUP in params for _, params in db.calls)
    assert all(GROUP not in sql for sql, _ in db.calls)
    db.failure = True
    assert client.get("/api/v1/analytics/events").status_code == 503
    assert all("gold_v2." not in sql for sql, _ in db.calls)


def test_route_validation_rejects_bad_ids_and_unbounded_padding():
    db = Database()
    client = app_client(db)
    assert (
        client.get(
            "/api/v1/analytics/search-monthly?normalization_group=bad"
        ).status_code
        == 422
    )
    assert (
        client.get(
            "/api/v1/analytics/search-monthly",
            params={
                "normalization_group": GROUP,
                "event_padding": 99,
            },
        ).status_code
        == 422
    )
    assert not db.calls


def test_disabled_analytics_is_503_without_querying_database():
    app = FastAPI()
    app.include_router(router)
    assert TestClient(app).get("/api/v1/analytics/events").status_code == 503


def test_startup_switches_all_three_sources_together(tmp_path):
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(compact_manifest()), encoding="utf-8")
    app = SimpleNamespace(
        state=SimpleNamespace(
            database=Database(),
            weather_trends_backend="conformed_v2",
            settings=SimpleNamespace(
                business_analytics_enabled=True, analytics_release_file=str(path)
            ),
        )
    )
    initialize_analytics(app)
    assert app.state.weather_trends_backend == "conformed_v3"
    assert len(app.state.database.calls) == 3
    assert app.state.business_analytics.release.backend == "conformed_v3"


def test_partial_readiness_keeps_previous_serving_and_no_partial_new_service(tmp_path):
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(compact_manifest()), encoding="utf-8")
    app = SimpleNamespace(
        state=SimpleNamespace(
            database=Database(failure=True),
            weather_trends_backend="conformed_v2",
            settings=SimpleNamespace(
                business_analytics_enabled=True, analytics_release_file=str(path)
            ),
        )
    )
    initialize_analytics(app)
    assert app.state.business_analytics is None
    assert app.state.weather_trends_backend == "conformed_v2"


def test_unavailable_new_release_falls_back_as_one_complete_group(tmp_path):
    class OnlyPreviousAvailable(Database):
        def fetch_all(self, sql, parameters):
            if "gold_candidate_conformed_v3" in sql:
                self.calls.append((sql, parameters))
                raise GoldReadinessError("New candidate unavailable")
            return super().fetch_all(sql, parameters)

    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(compact_manifest()), encoding="utf-8")
    app = SimpleNamespace(
        state=SimpleNamespace(
            database=OnlyPreviousAvailable(),
            weather_trends_backend="conformed_v2",
            settings=SimpleNamespace(
                business_analytics_enabled=True, analytics_release_file=str(path)
            ),
        )
    )
    initialize_analytics(app)
    assert app.state.business_analytics.release == known_v2_release()
    assert app.state.weather_trends_backend == "conformed_v2"
    assert app.state.business_analytics_fallback is True


def test_no_geography_does_not_attach_every_event_to_search():
    class UnknownSearchGeography(Database):
        def fetch_all(self, sql, parameters):
            rows = super().fetch_all(sql, parameters)
            if "f.interest_score" in sql:
                rows[0]["geo_id"] = None
            return rows

    db = UnknownSearchGeography()
    payload = BusinessAnalytics(db, known_v2_release()).search_monthly(GROUP)
    assert payload["event_count"] == 0 and payload["items"][0]["events"] == []
    assert len(db.calls) == 1


def test_explicit_legacy_rollback_is_not_overridden_by_new_analytics():
    db = Database()
    app = SimpleNamespace(
        state=SimpleNamespace(
            database=db,
            weather_trends_backend="legacy",
            settings=SimpleNamespace(
                business_analytics_enabled=True, weather_trends_gold_backend="legacy"
            ),
        )
    )
    initialize_analytics(app)
    assert app.state.business_analytics is None and not db.calls


def test_settings_without_new_analytics_flag_default_to_disabled(monkeypatch):
    def unexpected_manifest_read(*args):
        raise AssertionError("Disabled analytics must not read its manifest")

    monkeypatch.setattr(
        "travel_intelligence.api.business_analytics.load_release",
        unexpected_manifest_read,
    )
    db = Database()
    app = SimpleNamespace(
        state=SimpleNamespace(
            database=db,
            weather_trends_backend="conformed_v2",
            settings=SimpleNamespace(weather_trends_gold_backend="conformed_v2"),
        )
    )
    initialize_analytics(app)
    assert app.state.business_analytics is None
    assert app.state.business_analytics_fallback is False
    assert app.state.weather_trends_backend == "conformed_v2"
    assert db.calls == []


@pytest.mark.parametrize("value", [8602204462755146857, "0", "9223372036854775808"])
def test_manifest_requires_exact_positive_int64_strings(value):
    manifest = compact_manifest()
    manifest["snapshots"]["dim_date"] = value
    with pytest.raises(ValueError):
        release_from_manifest(manifest)


def test_known_v2_manifest_has_owner_acknowledged_pins():
    assert known_v2_release().snapshots() == V2_PINS


def write_evidence():
    inputs = {"synthetic_test_only": True}
    release = (
        "sha256:"
        + hashlib.sha256(
            json.dumps(inputs, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
    )
    write = {
        "mode": "WRITE",
        "build_inputs": inputs,
        "release_id": release,
        "namespace": "travel.gold_candidate_conformed_v3",
        "table_counts": COUNTS,
        "spark_schema_verified": True,
        "logical_keys_verified": True,
        "table_content_fingerprints": {name: "synthetic" for name in COUNTS},
        "table_snapshots": {
            name: {
                "table": "travel.gold_candidate_conformed_v3." + name,
                "snapshot_id": str(i + 1),
                "row_count": count,
                "spark_snapshot_verified": True,
                "status": "written",
            }
            for i, (name, count) in enumerate(COUNTS.items())
        },
    }
    rerun = copy.deepcopy(write)
    for pin in rerun["table_snapshots"].values():
        pin["status"] = "already_present"
    counts = [
        {"table_name": name, "records": str(count), "unique_keys": str(count)}
        for name, count in COUNTS.items()
    ]
    fks = [
        {"reference_name": c + "." + local, "orphan_keys": "0"}
        for c, local, _, _ in REFERENCES
    ]
    queries = [
        {"query_name": name, "records": str(count)}
        for name, count in EXPECTED_QUERY_COUNTS.items()
    ]
    return write, rerun, counts, fks, queries


def test_publication_requires_complete_counts_fks_and_unchanged_rerun():
    evidence = write_evidence()
    assert verify_evidence(*evidence) == manifest_from_write(evidence[0])
    evidence[3][0]["orphan_keys"] = "1"
    with pytest.raises(ValueError, match="FK"):
        verify_evidence(*evidence)


def test_publication_rejects_changed_rerun_or_missing_table_evidence():
    write, rerun, counts, fks, queries = write_evidence()
    rerun["table_snapshots"]["dim_date"]["snapshot_id"] = "99"
    with pytest.raises(ValueError, match="snapshot"):
        verify_evidence(write, rerun, counts, fks, queries)
    with pytest.raises(ValueError, match="count"):
        verify_evidence(write, write_evidence()[1], counts[:-1], fks, queries)


def test_publication_rejects_a_business_projection_that_multiplies_rows():
    write, rerun, counts, fks, queries = write_evidence()
    queries[0]["records"] = "10496"
    with pytest.raises(ValueError, match="changed grain"):
        verify_evidence(write, rerun, counts, fks, queries)


def test_malformed_date_is_a_readiness_failure():
    with pytest.raises(GoldReadinessError):
        day("not-a-source-date")
