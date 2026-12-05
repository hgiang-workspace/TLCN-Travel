"""Events candidate identities, date precision and shared keys on synthetic data."""

import copy
import importlib.util
import re
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from travel_intelligence.gold.conformed_events import (
    MAPPING_PATH,
    build_events,
    read_mapping,
    validate_events,
)
from travel_intelligence.gold.conformed_events_contracts import TABLES
from travel_intelligence.gold.conformed_m1 import build_candidate
from travel_intelligence.gold.conformed_services import build_services

ROOT = Path(__file__).resolve().parents[2]


def load_file(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def fixture():
    m2 = load_file(
        "event_base_service_fixture", "tests/unit/test_gold_conformed_services.py"
    )
    _, service_inputs, context, inputs = m2.fixture()
    inputs = copy.deepcopy(inputs)
    build = inputs["silver_inputs"]["weather"]["build_id"]
    inputs["silver_inputs"]["tourism_event"] = {
        "table": "travel.silver_v2.tourism_event",
        "snapshot_id": "1",
        "build_id": build,
    }
    inputs["resource_sha256"][MAPPING_PATH] = "fixture-event-mapping-hash"
    inputs["event_policy"] = "fixture-new-events-release"
    m1 = load_file("event_base_core_fixture", "tests/unit/test_gold_conformed_m1.py")
    weather, trends, kwargs = m1.fixture()
    kwargs["build_inputs"] = inputs
    core, _ = build_candidate(weather, trends, **kwargs)
    base, _ = build_services(core, service_inputs, context=context, build_inputs=inputs)
    geo = next(
        r["geo_id"] for r in base["dim_geography"] if r["geo_level"] == "travel_area"
    )
    mapping = {
        "Fixture province": {
            "source_label": "Fixture province",
            "geo_id": geo,
            "mapping_basis": "name_match",
        },
        "Unmapped province": {
            "source_label": "Unmapped province",
            "geo_id": "",
            "mapping_basis": "needs_review",
        },
    }
    events = [
        {
            "event_sk": f"source-event-row-{i}",
            "silver_build_id": build,
            "source_event_id": f"source-native-event-{i}",
            "event_name": f"Fixture event {i}",
            "event_type_raw": None,
            "description": "Fixture description",
            "location_raw": None,
            "source_url": "https://fixture.test/events",
            "source_record_sk": f"source-record-{i}",
            "mapping_sha256": "fixture-event-mapping-hash",
            "province_raw": province,
            "geo_id": values["geo_id"] or None,
            "mapping_basis": values["mapping_basis"],
            "mapping_status": "mapped" if values["geo_id"] else "unresolved",
            "start_date": date(2020, 5, 1),
            "end_date": date(2020, 5, 31),
            "collected_at_utc": datetime(2020, 6, 1, 23, 30, tzinfo=timezone.utc),
            "date_precision": "unverified",
        }
        for i, (province, values) in enumerate(mapping.items())
    ]
    return base, events, inputs, mapping


def build(base, events, inputs, mapping):
    return build_events(base, events, build_inputs=inputs, mapping=mapping)


def test_twenty_two_contracts_share_existing_dimensions_and_exact_field_sets():
    base, events, inputs, mapping = fixture()
    tables, report = build(base, events, inputs, mapping)
    assert len(tables) == len(TABLES) == 22
    assert len(tables["dim_source"]) == len(base["dim_source"]) + 1
    assert tables["dim_geography"] == base["dim_geography"]
    assert len(tables["dim_event"]) == 2 and len(tables["fact_event_occurrence"]) == 2
    assert report["events"]["old_serving_mapped_only_rows"] == 1
    assert report["events"]["mapping_status_counts"] == {
        "source_label_reporting_only": 1,
        "unresolved": 1,
    }
    for table in TABLES:
        fields = {
            s.strip().split()[0]
            for s in re.split(r",\s*(?![^()]*\))", table.columns_sql)
        }
        assert all(set(row) == fields for row in tables[table.name]), table.name


def test_unresolved_occurrence_is_retained_with_null_fk_not_invented_geography():
    tables, _ = build(*fixture())
    fact = next(
        r
        for r in tables["fact_event_occurrence"]
        if r["geography_mapping_status"] == "unresolved"
    )
    assert fact["venue_geography_sk"] is None and fact["domain_sk"] is None
    assert fact["event_count"] == 1
    alias = next(
        r
        for r in tables["bridge_geography_alias"]
        if r["source_label"] == "Unmapped province"
    )
    assert alias["geography_sk"] is None
    assert alias["evidence_hash"] == "fixture-event-mapping-hash"


def test_precision_is_preserved_and_collection_is_a_separate_date_role():
    tables, report = build(*fixture())
    assert report["events"]["date_precision_counts"] == {"unverified": 2}
    assert all(
        r["start_date_sk"] == 20200501
        and r["end_date_sk"] == 20200531
        and r["collected_date_sk"] == 20200602
        for r in tables["fact_event_occurrence"]
    )
    assert tables["dim_date"][-1]["date_sk"] == 20200630
    assert tables["dim_month"][-1]["month_sk"] == 202006


def test_same_source_event_multiple_occurrences_is_one_dimension_not_year_expansion():
    base, events, inputs, mapping = fixture()
    second = {
        **events[0],
        "event_sk": "another-source-occurrence",
        "start_date": date(2020, 6, 1),
        "end_date": date(2020, 6, 2),
    }
    tables, _ = build(base, [events[0], second], inputs, mapping)
    assert len(tables["dim_event"]) == 1
    assert len(tables["fact_event_occurrence"]) == 2
    assert {r["source_occurrence_id"] for r in tables["fact_event_occurrence"]} == {
        events[0]["event_sk"],
        "another-source-occurrence",
    }


def test_conflicting_descriptions_same_source_event_stop_instead_of_merging():
    base, events, inputs, mapping = fixture()
    second = {
        **events[0],
        "event_sk": "another-occurrence",
        "event_name": "Different name",
    }
    with pytest.raises(ValueError, match="Conflicting descriptions"):
        build(base, [events[0], second], inputs, mapping)


@pytest.mark.parametrize("kind", ["build", "hash", "geo", "dates"])
def test_changed_source_ownership_mapping_or_dates_is_rejected(kind):
    base, events, inputs, mapping = fixture()
    if kind == "build":
        events[0]["silver_build_id"] = "wrong-build"
    elif kind == "hash":
        events[0]["mapping_sha256"] = "changed-evidence"
    elif kind == "geo":
        events[0]["geo_id"] = "invented-geography"
    else:
        events[0]["end_date"] = date(2019, 1, 1)
    with pytest.raises(ValueError):
        build(base, events, inputs, mapping)


def test_event_order_does_not_change_content_or_mutate_base():
    base, events, inputs, mapping = fixture()
    before = copy.deepcopy(base)
    _, first = build(base, events, inputs, mapping)
    _, second = build(base, list(reversed(events)), inputs, mapping)
    assert first["table_content_fingerprints"] == second["table_content_fingerprints"]
    assert before == base


def test_fk_and_event_count_validation_reject_broken_fact():
    tables, _ = build(*fixture())
    release = tables["dim_event"][0]["release_id"]
    broken = copy.deepcopy(tables)
    broken["fact_event_occurrence"][0]["event_sk"] = "absent-event"
    with pytest.raises(ValueError, match="Orphan FK"):
        validate_events(broken, release)
    tables["fact_event_occurrence"][0]["event_count"] = 2
    with pytest.raises(ValueError, match="Inconsistent event"):
        validate_events(tables, release)


def test_mapping_duplicate_labels_fail_before_processing():
    raw = b"source_label,geo_id,mapping_basis\nA,,unresolved\nA,,unresolved\n"
    with pytest.raises(ValueError):
        read_mapping(raw)


def test_write_guard_precedes_spark(monkeypatch):
    cli = load_file(
        "conformed_events_cli_fixture", "scripts/gold/build_conformed_events.py"
    )
    monkeypatch.setattr(
        cli,
        "prepare",
        lambda root, args: ({"synthetic": True}, {}, {}, {}, {}, None, {}, {}),
    )
    with pytest.raises(ValueError, match="WRITE requires"):
        cli.main(["--execute-writes"])
