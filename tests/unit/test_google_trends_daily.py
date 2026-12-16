from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from travel_intelligence.ingestion import google_trends_daily as daily
from travel_intelligence.ingestion.bronze_read import pin_bronze_objects
from travel_intelligence.ingestion.bronze_writer import LocalObjectStore, publish_bronze
from travel_intelligence.ingestion.google_trends import (
    GoogleTrendsAccessDenied,
    PytrendsClient,
)

CATALOG = {
    "province": [{"province_id": "lam-dong", "name": "Lâm Đồng"}],
    "destination": [
        {
            "province_id": "lam-dong",
            "name": "Lâm Đồng",
            "destination_id": 37,
            "destination_type": "province",
        }
    ],
}
CUTOFF = datetime(2026, 12, 16, tzinfo=timezone.utc)


def test_internal_gaps_are_planned_and_context_is_bounded():
    scope = daily.scope_for(CUTOFF, "2026-12-01", "2026-12-13")
    expected = daily.expected_keys(daily.targets_from_catalog(CATALOG), scope)
    assert len(expected) == 13
    covered = {k for k in expected if k[-1] != date(2026, 12, 5)}
    missing = expected - covered
    assert len(missing) == 1
    [(first, last)] = daily.request_windows([k[-1] for k in missing])
    assert last == date(2026, 12, 5) and last - first == timedelta(days=89)
    assert list(daily.request_windows([])) == []


def test_scope_excludes_recent_dates_and_unknown_provinces():
    with pytest.raises(ValueError, match="three days"):
        daily.scope_for(CUTOFF, "2026-12-01", "2026-12-15")
    with pytest.raises(ValueError, match="Unknown province"):
        daily.targets_from_catalog(CATALOG, ["unknown"])


def make_capture(tmp_path, values=(21, 33), flags=(False, False), hours=24):
    target = daily.targets_from_catalog(CATALOG)[0]
    start = datetime(2026, 12, 1, tzinfo=timezone.utc)
    points = [
        {
            "time": str(int((start + timedelta(hours=hours * n)).timestamp())),
            "value": [v],
            "isPartial": p,
        }
        for n, (v, p) in enumerate(zip(values, flags))
    ]
    batch = daily.collect(
        target,
        date(2026, 12, 1),
        date(2026, 12, 2),
        CUTOFF,
        SimpleNamespace(fetch=lambda _: {"default": {"timelineData": points}}),
    )
    store = LocalObjectStore(tmp_path)
    result = publish_bronze(store, batch)
    pins = pin_bronze_objects(store, [result.manifest_key])
    return store, pins


def test_finalized_capture_has_exact_seven_columns_and_partial_stays_missing(tmp_path):
    store, pins = make_capture(tmp_path, flags=(False, True))
    scope = daily.scope_for(CUTOFF, "2026-12-01", "2026-12-02")
    rows, quality = daily.read_daily(store, pins, CATALOG, scope, CUTOFF)
    assert len(rows) == 1 and rows[0]["interest_score"] == 21
    assert set(rows[0]) == {
        *daily.KEY,
        "destination_id",
        "interest_score",
        "source_is_partial",
    }
    assert quality["partial_points"] == 1


def test_hourly_response_is_not_coerced_to_daily(tmp_path):
    with pytest.raises(ValueError, match="daily data"):
        make_capture(tmp_path, hours=1)


def test_access_denial_stops_without_retry(monkeypatch):
    import pytrends.request
    from pytrends import exceptions

    denied = exceptions.TooManyRequestsError(
        "denied", SimpleNamespace(status_code=429, text="blocked")
    )
    client = Mock()
    client.build_payload.side_effect = denied
    monkeypatch.setattr(pytrends.request, "TrendReq", lambda **_: client)
    monkeypatch.setattr(
        "travel_intelligence.ingestion.google_trends.time.sleep", lambda _: None
    )
    with pytest.raises(GoogleTrendsAccessDenied, match="429"):
        PytrendsClient(5, 3, 30, stop_on_denied=True).fetch(
            {
                "keyword": "du lịch Lâm Đồng",
                "start": "2026-12-01",
                "end": "2026-12-13",
                "search_geo": "VN",
                "category": 0,
                "property": "",
            }
        )
    assert client.build_payload.call_count == 1


def test_definitions_register_daily_assets_once(monkeypatch):
    dg = pytest.importorskip("dagster")
    from orchestration.dagster.definitions import defs
    from orchestration.dagster.google_trends_assets import BRONZE_KEY, SILVER_KEY
    from orchestration.dagster.resources import ObservationResource

    monkeypatch.setattr(
        ObservationResource,
        "discover_tables",
        lambda _: (("silver_v2", "google_trends_daily"),),
    )
    loaded = defs()
    dg.Definitions.validate_loadable(loaded)
    for name in (
        "collect_google_trends_daily",
        "load_google_trends_daily",
        "google_trends_daily_pipeline",
    ):
        dg.validate_run_config(loaded.resolve_job_def(name), {})
    assert BRONZE_KEY in loaded.resolve_asset_graph().get(SILVER_KEY).parent_keys
