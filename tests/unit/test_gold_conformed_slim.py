"""V4 dimension removal keeps native identities, measures, NULLs and evidence."""

import copy
import importlib.util
from datetime import datetime
from pathlib import Path

import pytest

from travel_intelligence.gold.conformed_slim import project_slim, validate_slim
from travel_intelligence.gold.conformed_slim_contracts import (
    BUSINESS_GRAINS,
    NAMESPACE,
    PLACE_FACTS,
    PLACE_FIELDS,
    REFERENCES,
    TABLES,
    VIDEO_FIELDS,
    definitions,
)
from travel_intelligence.gold.conformed_slim_queries import business_queries

ROOT = Path(__file__).resolve().parents[2]


def fixture():
    spec = importlib.util.spec_from_file_location(
        "slim_v3_fixture", ROOT / "tests/unit/test_gold_conformed_compact.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    lean, release = module.fixture()
    video, comment = module.comment_fixture(lean)
    parent, _ = module.project_compact(
        lean, release=release, comments=[comment], video_rows=[video]
    )
    return parent, release


def project(parent, parent_release):
    return project_slim(
        parent,
        parent_release=parent_release,
        release="sha256:" + "c" * 64,
        run_id="test-run",
        built_at=datetime(2026, 12, 2),
        config_fingerprint="test-config",
    )


def test_seventeen_tables_have_no_removed_dimensions_or_dangling_foreign_keys():
    parent, release = fixture()
    tables, report = project(parent, release)
    assert len(TABLES) == len(tables) == 17 and len(REFERENCES) == 42
    assert len(BUSINESS_GRAINS) == 8
    assert not {"dim_source_place", "dim_video"} & set(tables)
    assert not any(
        parent in {"dim_source_place", "dim_video"} for _, _, parent, _ in REFERENCES
    )
    assert report["inline_projection"]["retained_values_changed"] is False
    for table in TABLES:
        fields = definitions(table)
        assert "source_place_sk" not in fields and "video_sk" not in fields
        assert all(set(row) == set(fields) for row in tables[table.name])


def test_place_attributes_and_native_identity_are_in_all_three_place_facts():
    parent, release = fixture()
    tables, _ = project(parent, release)
    lookup = {row["source_place_sk"]: row for row in parent["dim_source_place"]}
    for name in PLACE_FACTS:
        for before, after in zip(parent[name], tables[name], strict=True):
            context = lookup[before["source_place_sk"]]
            for source, target in PLACE_FIELDS.items():
                assert after[target] == context[source]
            assert after["source_sk"] == before["source_sk"]
            assert after["source_release_id"] == before["source_release_id"]


def test_video_context_keeps_comment_author_and_video_author_separate():
    parent, release = fixture()
    parent["dim_video"][0]["author_raw"] = "video-author"
    parent["fact_comment_occurrence"][0]["author_raw"] = "comment-author"
    tables, _ = project(parent, release)
    comments = tables["fact_comment_occurrence"]
    assert comments[0]["author_raw"] == "comment-author"
    assert comments[0]["video_author_raw"] == "video-author"
    assert (
        comments[0]["comment_text"]
        == parent["fact_comment_occurrence"][0]["comment_text"]
    )
    assert comments[0]["posted_time_status"] == "not_available_in_source"
    assert (
        comments[0]["evidence_observation_ids"]
        == parent["fact_comment_occurrence"][0]["evidence_observation_ids"]
    )
    assert comments[0]["video_posted_at_utc"] is None


def test_video_context_fields_and_nulls_are_copied_without_using_a_latest_observation():
    parent, release = fixture()
    tables, _ = project(parent, release)
    lookup = {row["video_sk"]: row for row in parent["dim_video"]}
    for name in ("fact_video_observation", "fact_comment_occurrence"):
        for before, after in zip(parent[name], tables[name], strict=True):
            for source, target in VIDEO_FIELDS.items():
                assert after[target] == lookup[before["video_sk"]][source]
    assert len(tables["fact_video_observation"]) == len(
        parent["fact_video_observation"]
    )


def test_native_place_keys_are_scoped_by_source_and_do_not_merge_providers():
    parent, release = fixture()
    seen = set()
    for row in parent["dim_source_place"]:
        if row["source_sk"] not in seen:
            row["source_place_key"] = "same-native-id"
            seen.add(row["source_sk"])
    assert len(seen) >= 2
    tables, _ = project(parent, release)
    rows = [
        r
        for r in tables["fact_place_observation"]
        if r["source_place_key"] == "same-native-id"
    ]
    assert len({r["source_sk"] for r in rows}) >= 2


def test_unrepresented_dimension_members_are_not_silently_dropped():
    parent, release = fixture()
    extra = dict(
        parent["dim_video"][0], video_sk="unused-member", source_video_id="unused-video"
    )
    parent["dim_video"].append(extra)
    with pytest.raises(ValueError, match="unrepresented"):
        project(parent, release)


def test_inline_native_video_membership_is_checked_after_dimension_removal():
    parent, release = fixture()
    tables, _ = project(parent, release)
    tables["bridge_video_keyword"][0]["source_video_id"] = "unknown-video"
    with pytest.raises(ValueError, match="Unknown native video"):
        validate_slim(tables, "sha256:" + "c" * 64)


def test_conflicting_repeated_video_description_is_rejected():
    parent, release = fixture()
    tables, _ = project(parent, release)
    tables["fact_comment_occurrence"][0]["video_content_url"] = (
        "https://different.invalid"
    )
    with pytest.raises(ValueError, match="Conflicting inline context"):
        validate_slim(tables, "sha256:" + "c" * 64)


def test_projection_is_repeatable_and_does_not_mutate_parent():
    parent, release = fixture()
    original = copy.deepcopy(parent)
    first, report1 = project(parent, release)
    second, report2 = project(parent, release)
    assert parent == original
    assert first == second
    assert (
        report1["table_content_fingerprints"] == report2["table_content_fingerprints"]
    )


def test_all_business_recipes_use_inline_values_without_old_dimension_joins():
    pins = {
        t.name: {"table": f"travel.{NAMESPACE}.{t.name}", "snapshot_id": "1"}
        for t in TABLES
    }
    queries = business_queries(pins, "sha256:" + "c" * 64)
    assert len(queries) == 10
    for sql in queries.values():
        assert "dim_source_place" not in sql and "dim_video" not in sql
        assert "gold_candidate_conformed_v3" not in sql
    assert (
        "PARTITION BY source_sk, platform, source_video_id" in queries["video_latest"]
    )


def test_write_requires_matching_release_before_loading_spark(monkeypatch):
    from scripts.gold import build_conformed_slim

    monkeypatch.setattr(
        build_conformed_slim, "prepare", lambda root, path: ({"fixture": True}, {})
    )
    with pytest.raises(ValueError, match="WRITE requires"):
        build_conformed_slim.main(["--execute-writes"])


def evidence_fixture():
    from scripts.gold.build_conformed_slim import COUNTS
    from travel_intelligence.gold.conformed_business_queries import (
        EXPECTED_QUERY_COUNTS,
    )
    from travel_intelligence.gold.conformed_m1 import fingerprint
    from travel_intelligence.gold.conformed_slim_contracts import INLINE_REFERENCE_NAMES

    inputs = {"fixture_only": True}
    write = {
        "mode": "WRITE",
        "release_id": fingerprint(inputs),
        "build_inputs": inputs,
        "namespace": "travel." + NAMESPACE,
        "table_counts": COUNTS,
        "spark_schema_verified": True,
        "logical_keys_verified": True,
        "parent_gold_verified": True,
        "parent_data_modified": False,
        "api_cutover_performed": False,
        "table_content_fingerprints": {name: "fixture-hash" for name in COUNTS},
        "table_snapshots": {
            name: {
                "table": f"travel.{NAMESPACE}.{name}",
                "snapshot_id": "100",
                "row_count": count,
                "status": "written",
                "spark_snapshot_verified": True,
            }
            for name, count in COUNTS.items()
        },
    }
    rerun = copy.deepcopy(write)
    for pin in rerun["table_snapshots"].values():
        pin["status"] = "already_present"
    counts = [
        {"table_name": n, "records": str(v), "unique_keys": str(v)}
        for n, v in COUNTS.items()
    ]
    fks = [
        {"reference_name": f"{child}.{local}", "orphan_keys": "0"}
        for child, local, _, _ in REFERENCES
    ]
    native = [{"reference_name": n, "orphan_keys": "0"} for n in INLINE_REFERENCE_NAMES]
    queries = [
        {"query_name": n, "records": str(v)} for n, v in EXPECTED_QUERY_COUNTS.items()
    ]
    return [write, rerun, counts, fks, native, queries, inputs]


def test_owner_gate_requires_every_table_reference_query_and_unchanged_snapshot():
    from scripts.gold.verify_slim_evidence import verify

    evidence = verify(*evidence_fixture())
    assert evidence["status"] == "PASS" and evidence["table_count"] == 17
    assert evidence["api_cutover_performed"] is False


@pytest.mark.parametrize(
    "case", ["missing_native", "orphan", "snapshot", "grain", "int64", "fingerprint"]
)
def test_owner_gate_rejects_incomplete_or_changed_evidence(case):
    from scripts.gold.verify_slim_evidence import verify

    evidence = evidence_fixture()
    write, rerun, _, fks, native, queries, _ = evidence
    name = next(iter(write["table_snapshots"]))
    if case == "missing_native":
        native.pop()
    elif case == "orphan":
        fks[0]["orphan_keys"] = "1"
    elif case == "snapshot":
        rerun["table_snapshots"][name]["snapshot_id"] = "101"
    elif case == "grain":
        queries[0]["records"] = "1"
    elif case == "int64":
        write["table_snapshots"][name]["snapshot_id"] = "9223372036854775808"
    elif case == "fingerprint":
        write["table_content_fingerprints"].pop(name)
    with pytest.raises(ValueError):
        verify(*evidence)
