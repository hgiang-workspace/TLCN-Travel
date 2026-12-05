"""V5 removes only aspect dimension; transport naming preserves its identities."""

import copy
import importlib.util
from datetime import datetime
from pathlib import Path

import pytest

from travel_intelligence.gold.conformed_simple import project_simple, validate_simple
from travel_intelligence.gold.conformed_simple_contracts import (
    ASPECT_FACT,
    ASPECT_FIELDS,
    BUSINESS_GRAINS,
    KEYS,
    NAMESPACE,
    REFERENCES,
    TABLES,
    definitions,
)
from travel_intelligence.gold.conformed_simple_queries import business_queries
from travel_intelligence.gold.conformed_slim import CHANGED_METADATA

ROOT = Path(__file__).resolve().parents[2]
RELEASE = "sha256:" + "d" * 64


def v4_helpers():
    spec = importlib.util.spec_from_file_location(
        "simple_v4_fixture", ROOT / "tests/unit/test_gold_conformed_slim.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def fixture():
    helpers = v4_helpers()
    v3, release = helpers.fixture()
    tables, _ = helpers.project(v3, release)
    return tables, "sha256:" + "c" * 64


def project(parent, parent_release):
    return project_simple(
        parent,
        parent_release=parent_release,
        release=RELEASE,
        run_id="test",
        built_at=datetime(2026, 12, 2),
        config_fingerprint="test",
    )


def test_sixteen_tables_six_dimensions_and_no_aspect_dimension_fk():
    parent, release = fixture()
    tables, report = project(parent, release)
    assert len(TABLES) == len(tables) == 16 and len(REFERENCES) == 41
    assert sum(t.name.startswith("dim_") for t in TABLES) == 6
    assert len(BUSINESS_GRAINS) == 8
    assert not {"dim_aspect", "dim_operator", "dim_video", "dim_source_place"} & set(
        tables
    )
    assert "dim_transport_operator" in tables
    assert "aspect_sk" not in definitions(
        next(t for t in TABLES if t.name == ASPECT_FACT)
    )
    assert set(KEYS) == set(tables)
    assert report["inline_projection"]["retained_values_changed"] is False


def test_aspect_values_taxonomy_and_measures_are_preserved_exactly():
    parent, release = fixture()
    tables, _ = project(parent, release)
    lookup = {r["aspect_sk"]: r for r in parent["dim_aspect"]}
    for before, after in zip(parent[ASPECT_FACT], tables[ASPECT_FACT], strict=True):
        assert {c: after[c] for c in ASPECT_FIELDS} == {
            c: lookup[before["aspect_sk"]][c] for c in ASPECT_FIELDS
        }
        for c in set(before) - {"aspect_sk"} - CHANGED_METADATA:
            assert before[c] == after[c]


def test_operator_rename_keeps_keys_source_scope_names_and_transport_fact():
    parent, release = fixture()
    tables, _ = project(parent, release)
    for before, after in zip(
        parent["dim_operator"], tables["dim_transport_operator"], strict=True
    ):
        for c in set(before) - CHANGED_METADATA:
            assert before[c] == after[c]
    for before, after in zip(
        parent["fact_transport_offer_snapshot"],
        tables["fact_transport_offer_snapshot"],
        strict=True,
    ):
        assert before["operator_sk"] == after["operator_sk"]
        assert before["price_vnd"] == after["price_vnd"]
        assert before["duration_min"] == after["duration_min"]


def test_taxonomy_versions_do_not_collapse_same_aspect_code():
    parent, release = fixture()
    original = parent[ASPECT_FACT][0]
    context = next(
        r for r in parent["dim_aspect"] if r["aspect_sk"] == original["aspect_sk"]
    )
    parent["dim_aspect"].append(
        dict(context, aspect_sk="new-taxonomy", taxonomy_version="v-next")
    )
    parent[ASPECT_FACT].append(
        dict(original, aspect_sk="new-taxonomy", review_aspect_sk="new-aspect-row")
    )
    tables, _ = project(parent, release)
    assert len(tables[ASPECT_FACT]) == len(parent[ASPECT_FACT])
    assert {
        r["taxonomy_version"]
        for r in tables[ASPECT_FACT]
        if r["aspect_code"] == context["aspect_code"]
    } >= {context["taxonomy_version"], "v-next"}


def test_unused_aspect_member_is_not_silently_discarded():
    parent, release = fixture()
    parent["dim_aspect"].append(dict(parent["dim_aspect"][0], aspect_sk="unused"))
    with pytest.raises(ValueError, match="unrepresented"):
        project(parent, release)


def test_repeated_aspect_identity_cannot_have_conflicting_name():
    parent, release = fixture()
    tables, _ = project(parent, release)
    tables[ASPECT_FACT].append(
        dict(
            tables[ASPECT_FACT][0],
            review_aspect_sk="different-pk",
            enrichment_generation_id="different-generation",
            aspect_name="wrong-name",
        )
    )
    with pytest.raises(ValueError, match="Conflicting inline context"):
        validate_simple(tables, RELEASE)


def test_renamed_operator_foreign_key_still_rejects_orphans():
    parent, release = fixture()
    tables, _ = project(parent, release)
    tables["fact_transport_offer_snapshot"][0]["operator_sk"] = "missing-operator"
    with pytest.raises(ValueError, match="Orphan V5 FK"):
        validate_simple(tables, RELEASE)


def test_projection_is_repeatable_without_parent_mutation():
    parent, release = fixture()
    before = copy.deepcopy(parent)
    first, report1 = project(parent, release)
    second, report2 = project(parent, release)
    assert parent == before and first == second
    assert (
        report1["table_content_fingerprints"] == report2["table_content_fingerprints"]
    )


def test_business_queries_use_inline_aspect_and_renamed_transport_dimension():
    pins = {n: {"table": f"travel.{NAMESPACE}.{n}", "snapshot_id": "1"} for n in KEYS}
    queries = business_queries(pins, RELEASE)
    assert len(queries) == 10
    assert "LEFT JOIN dim_transport_operator" in queries["transport_offers"]
    for sql in queries.values():
        assert "dim_aspect" not in sql and "dim_operator" not in sql
        assert "gold_candidate_conformed_v4" not in sql


def test_write_guard_runs_before_loading_spark(monkeypatch):
    from scripts.gold import build_conformed_simple

    monkeypatch.setattr(
        build_conformed_simple, "prepare", lambda root, path: ({"fixture": True}, {})
    )
    with pytest.raises(ValueError, match="WRITE requires"):
        build_conformed_simple.main(["--execute-writes"])


def evidence_fixture():
    from scripts.gold.build_conformed_simple import COUNTS

    data = v4_helpers().evidence_fixture()
    for report in data[:2]:
        report["namespace"] = "travel." + NAMESPACE
        report["table_counts"] = COUNTS
        report["table_content_fingerprints"].pop("dim_aspect")
        report["table_content_fingerprints"]["dim_transport_operator"] = report[
            "table_content_fingerprints"
        ].pop("dim_operator")
        report["table_snapshots"].pop("dim_aspect")
        report["table_snapshots"]["dim_transport_operator"] = report[
            "table_snapshots"
        ].pop("dim_operator")
        for name, pin in report["table_snapshots"].items():
            pin["table"] = f"travel.{NAMESPACE}.{name}"
    data[2] = [
        {"table_name": n, "records": str(v), "unique_keys": str(v)}
        for n, v in COUNTS.items()
    ]
    data[3] = [
        {"reference_name": f"{c}.{f}", "orphan_keys": "0"} for c, f, _, _ in REFERENCES
    ]
    return data


def test_evidence_gate_checks_new_table_set_and_unchanged_snapshots():
    from scripts.gold.verify_simple_evidence import verify

    report = verify(*evidence_fixture())
    assert report["table_count"] == 16 and report["dimensions"] == 6
    assert report["fk_checks"] == 41 and report["api_cutover_performed"] is False


@pytest.mark.parametrize("case", ["old_name", "missing_native", "changed_snapshot"])
def test_owner_gate_rejects_old_schema_or_incomplete_receipts(case):
    from scripts.gold.verify_simple_evidence import verify

    data = evidence_fixture()
    if case == "old_name":
        data[0]["table_snapshots"]["dim_operator"] = data[0]["table_snapshots"].pop(
            "dim_transport_operator"
        )
    elif case == "missing_native":
        data[4].pop()
    else:
        data[1]["table_snapshots"]["dim_transport_operator"]["snapshot_id"] = "101"
    with pytest.raises(ValueError):
        verify(*data)
