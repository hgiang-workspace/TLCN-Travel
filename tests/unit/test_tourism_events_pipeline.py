import json
from dataclasses import asdict
from datetime import date

import pytest

from travel_intelligence.ingestion.adapters import adapt_tourism_events
from travel_intelligence.silver.events import normalize_events


@pytest.fixture
def event(tmp_path):
    row = {
        "event_id": "one",
        "event_name": "Source Event",
        "event_type": "festival",
        "province": "Da Lat",
        "province_id": "lam-dong",
        "destination_id": 78,
        "location": "Da Lat",
        "description": "Original description",
        "start_date": "2026-01-01",
        "end_date": "2026-01-02",
        "source": "vietnam_tourism",
        "source_url": "https://example.test/event",
        "image_url": None,
        "crawl_time": "2026-01-01T00:00:00+00:00",
    }
    path = tmp_path / "events.json"
    path.write_text(json.dumps([row]))
    batch = adapt_tourism_events(path)
    return asdict(batch.rows[0])


def test_minimal_event_schema_and_stable_source_identity(event):
    rows, report = normalize_events([event], {"lam-dong"}, {78: "lam-dong"})
    row = rows[0]
    assert len(row) == 11 and row["event_id"] == "one" and row["destination_id"] == 78
    assert row["start_date"] == date(2026, 1, 1) and report["input_rows"] == 1
    assert "geo_id" not in row and "collected_at_utc" not in row
    with pytest.raises(ValueError, match="Duplicate"):
        normalize_events([event, event], {"lam-dong"}, {78: "lam-dong"})


def test_event_conflicting_fk_and_invalid_dates_fail(event):
    with pytest.raises(ValueError, match="conflict"):
        normalize_events([event], {"lam-dong"}, {78: "ha-noi"})
    payload = json.loads(event["payload_json"])
    payload["end_date"] = "2025-12-01"
    event["payload_json"] = json.dumps(payload)
    with pytest.raises(ValueError, match="start_date"):
        normalize_events([event], {"lam-dong"}, {78: "lam-dong"})


def test_new_jobs_are_registered_and_defaults_work(monkeypatch):
    dg = pytest.importorskip("dagster")
    from orchestration.dagster.definitions import defs
    from orchestration.dagster.event_assets import BRONZE_KEY, SILVER_KEY
    from orchestration.dagster.resources import ObservationResource

    monkeypatch.setattr(
        ObservationResource,
        "discover_tables",
        lambda _: (("silver_v2", "tourism_events"),),
    )
    loaded = defs()
    dg.Definitions.validate_loadable(loaded)
    for name, keys in {
        "import_events_bronze": {BRONZE_KEY},
        "load_tourism_events": {SILVER_KEY},
        "events_raw_to_silver": {BRONZE_KEY, SILVER_KEY},
    }.items():
        job = loaded.resolve_job_def(name)
        assert job.asset_layer.executable_asset_keys == keys
        dg.validate_run_config(job, {})
    assert BRONZE_KEY in loaded.resolve_asset_graph().get(SILVER_KEY).parent_keys
