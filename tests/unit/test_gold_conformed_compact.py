"""Inlining two context dimensions preserves identities, measures and NULLs."""

import copy
import importlib.util
from pathlib import Path

import pytest

from travel_intelligence.gold.conformed_business_queries import business_queries
from travel_intelligence.gold.conformed_compact import project_compact, validate_compact
from travel_intelligence.gold.conformed_compact_contracts import (
    BUSINESS_GRAINS,
    COMMENTS,
    EVENT_CONTEXT_FIELDS,
    KEYS,
    NAMESPACE,
    POINT_FIELDS,
    REFERENCES,
    REQUEST_FIELDS,
    TABLES,
    TRENDS,
    VERSION,
    WEATHER,
    definitions,
)
from travel_intelligence.gold.conformed_lean import project_lean
from travel_intelligence.gold.conformed_m1 import fingerprint

ROOT = Path(__file__).resolve().parents[2]


def fixture():
    path = ROOT / "tests/unit/test_gold_conformed_lean.py"
    spec = importlib.util.spec_from_file_location("compact_lean_fixture", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    full, inputs = module.fixture()
    lean, _ = project_lean(full, build_inputs=inputs)
    return lean, fingerprint(inputs)


def test_nineteen_tables_keep_shared_dimensions_and_business_facts():
    lean, release = fixture()
    compact, report = project_compact(lean, release=release)
    assert len(compact) == len(TABLES) == 19
    assert len(REFERENCES) == 50
    assert not {
        "dim_weather_point",
        "dim_trends_request",
        "dim_month",
        "fact_event_occurrence",
    } & set(compact)
    assert len(BUSINESS_GRAINS) == 8
    assert {"dim_source", "dim_source_place", "dim_date"} <= set(compact)
    assert report["compact_projection"]["retained_table_row_counts_unchanged"] is True
    for table in TABLES:
        assert all(set(row) == set(definitions(table)) for row in compact[table.name])


def test_weather_point_values_and_unknown_coordinates_are_inlined_exactly():
    lean, release = fixture()
    compact, _ = project_compact(lean, release=release)
    points = {r["weather_point_sk"]: r for r in lean["dim_weather_point"]}
    for before, after in zip(lean[WEATHER], compact[WEATHER], strict=True):
        point = points[before["weather_point_sk"]]
        assert "weather_point_sk" not in after
        for key in POINT_FIELDS:
            assert after[key] == point[key]
        for key in (
            "weather_request_id",
            "temperature_mean_c",
            "rain_sum_mm",
            "expected_days",
            "valid_rain_days",
        ):
            assert after[key] == before[key]


def test_trends_request_window_scope_and_raw_normalization_group_are_preserved():
    lean, release = fixture()
    compact, _ = project_compact(lean, release=release)
    requests = {r["request_sk"]: r for r in lean["dim_trends_request"]}
    for before, after in zip(lean[TRENDS], compact[TRENDS], strict=True):
        request = requests[before["request_sk"]]
        assert "request_sk" not in after
        for key in REQUEST_FIELDS:
            assert after[key] == request[key]
        assert after["keyword_sk"] == request["keyword_sk"]
        assert after["interest_score"] == before["interest_score"]


def test_unrepresented_point_cannot_be_silently_discarded():
    lean, release = fixture()
    extra = dict(lean["dim_weather_point"][0], weather_point_sk="unused-point")
    lean["dim_weather_point"].append(extra)
    with pytest.raises(ValueError, match="members not represented"):
        project_compact(lean, release=release)


def test_duplicate_inline_business_grain_is_rejected():
    lean, release = fixture()
    compact, _ = project_compact(lean, release=release)
    duplicate = dict(compact[TRENDS][0], search_interest_sk="another-pk")
    compact[TRENDS].append(duplicate)
    with pytest.raises(ValueError, match="duplicate"):
        validate_compact(compact, release)


def test_inline_request_does_not_accept_changed_normalization_scope():
    lean, release = fixture()
    compact, _ = project_compact(lean, release=release)
    compact[TRENDS][0]["normalization_scope"] = "rebased_by_dashboard"
    with pytest.raises(ValueError, match="inline Trends context"):
        validate_compact(compact, release)


def test_source_and_source_place_values_are_unchanged_except_contract_version():
    lean, release = fixture()
    compact, _ = project_compact(lean, release=release)
    for name in ("dim_source", "dim_source_place"):
        for before, after in zip(lean[name], compact[name], strict=True):
            assert after == dict(before, contract_version=VERSION)


def test_projection_is_repeatable_and_does_not_mutate_v2():
    lean, release = fixture()
    before = copy.deepcopy(lean)
    _, first = project_compact(lean, release=release)
    _, second = project_compact(lean, release=release)
    assert first["table_content_fingerprints"] == second["table_content_fingerprints"]
    assert lean == before


def test_event_dimension_contains_each_occurrence_without_losing_dates_or_identity():
    lean, release = fixture()
    compact, report = project_compact(lean, release=release)
    assert report["compact_projection"]["event_context_in_dimension"] is True
    identities = {r["event_sk"]: r for r in lean["dim_event"]}
    contexts = {r["event_sk"]: r for r in compact["dim_event"]}
    for occurrence in lean["fact_event_occurrence"]:
        context = contexts[occurrence["event_occurrence_sk"]]
        identity = identities[occurrence["event_sk"]]
        assert context["source_event_id"] == identity["source_event_id"]
        for field in EVENT_CONTEXT_FIELDS:
            assert context[field] == occurrence[field]
        assert context["event_name"] == identity["event_name"]
        assert context["source_url"] == identity["source_url"]
    assert len(contexts) == len(lean["fact_event_occurrence"])


def test_repeated_source_event_identity_keeps_separate_occurrences():
    lean, release = fixture()
    occurrence = dict(lean["fact_event_occurrence"][0])
    occurrence.update(
        event_occurrence_sk="second-occurrence", source_occurrence_id="native-second"
    )
    lean["fact_event_occurrence"].append(occurrence)
    compact, _ = project_compact(lean, release=release)
    assert len(compact["dim_event"]) == len(lean["fact_event_occurrence"])
    assert len({r["event_sk"] for r in compact["dim_event"]}) == len(
        compact["dim_event"]
    )


def test_nonconstant_event_measure_prevents_folding_into_dimension():
    lean, release = fixture()
    lean["fact_event_occurrence"][0]["event_count"] = 3
    with pytest.raises(ValueError):
        project_compact(lean, release=release)


def test_review_denominators_are_not_copied_to_aspect_rows():
    lean, release = fixture()
    compact, _ = project_compact(lean, release=release)
    assert compact["fact_review_corpus_snapshot"] == [
        dict(row, contract_version=VERSION)
        for row in lean["fact_review_corpus_snapshot"]
    ]
    assert all(
        "eligible_review_count" not in row
        for row in compact["fact_review_aspect_snapshot"]
    )


def test_every_fact_has_a_unique_business_grain_and_all_dimensions_are_referenced():
    tables = {t.name for t in TABLES}
    assert set(BUSINESS_GRAINS) == {name for name in tables if name.startswith("fact_")}
    parents = {parent for _, _, parent, _ in REFERENCES}
    assert {name for name in tables if name.startswith("dim_")} <= parents | {
        "dim_event"
    }


def comment_fixture(lean):
    video = lean["dim_video"][0]
    source_video = {
        "video_sk": "silver-video",
        "platform": video["platform"],
        "source_video_id": video["source_video_id"],
        "observations": [{"observation_id": "source-observation"}],
    }
    comment = {
        "comment_sk": "silver-comment",
        "video_sk": "silver-video",
        "platform": video["platform"],
        "source_video_id": video["source_video_id"],
        "comment_key": "exact-native-or-dedup-key",
        "source_comment_id_raw": None,
        "comment_text": "❤️❤️❤️",
        "author_raw": None,
        "dedup_basis": "exact_author_text_within_video",
        "evidence_observation_ids": ["source-observation"],
        "bronze_source_record_id": "record",
        "bronze_source_row_index": 0,
        "bronze_batch_id": "batch",
        "bronze_manifest_key": "manifest.json",
        "bronze_manifest_sha256": "hash",
        "bronze_parquet_key": "part.parquet",
        "bronze_parquet_sha256": "hash",
    }
    return source_video, comment


def test_comments_preserve_emoji_only_occurrences_and_unknown_posted_times():
    lean, release = fixture()
    video, comment = comment_fixture(lean)
    tables, report = project_compact(
        lean, release=release, comments=[comment], video_rows=[video]
    )
    row = tables[COMMENTS][0]
    assert row["comment_text"] == comment["comment_text"]
    assert row["source_comment_id_raw"] is None and row["author_raw"] is None
    assert row["posted_time_status"] == "not_available_in_source"
    assert row["comment_count"] == 1
    assert row["video_sk"] == lean["dim_video"][0]["video_sk"]
    assert report["compact_projection"]["comment_occurrence_count"] == 1
    assert "posted_date_sk" not in row


def test_comment_video_mismatch_is_not_silently_reassigned():
    lean, release = fixture()
    video, comment = comment_fixture(lean)
    comment["source_video_id"] = "another-video"
    with pytest.raises(ValueError, match="pinned source video"):
        project_compact(lean, release=release, comments=[comment], video_rows=[video])


def test_duplicate_comments_or_wrong_observation_evidence_are_rejected():
    lean, release = fixture()
    video, comment = comment_fixture(lean)
    with pytest.raises(ValueError, match="duplicate"):
        project_compact(
            lean, release=release, comments=[comment, comment], video_rows=[video]
        )
    comment["evidence_observation_ids"] = ["observation-of-another-video"]
    with pytest.raises(ValueError, match="another video observation"):
        project_compact(lean, release=release, comments=[comment], video_rows=[video])


def test_business_queries_reuse_facts_without_joining_video_cohorts_into_counters():
    pins = {
        t.name: {"table": f"travel.{NAMESPACE}.{t.name}", "snapshot_id": "1"}
        for t in TABLES
    }
    queries = business_queries(pins, "sha256:" + "a" * 64)
    latest = queries["video_latest"].split("SELECT * FROM (", 1)[1]
    assert "PARTITION BY video_sk" in latest and "SUM(" not in latest
    assert "JOIN bridge_video_keyword" not in latest
    assert "FROM dim_event e" in queries["event_context"]
    assert "fact_event_occurrence AS" not in queries["event_context"]
    assert "FROM fact_comment_occurrence f" in queries["comment_occurrences"]


def test_new_search_area_reference_targets_shared_geography():
    assert (
        TRENDS,
        "search_area_geography_sk",
        "dim_geography",
        "geography_sk",
    ) in REFERENCES
    assert not any(
        c in {"dim_weather_point", "dim_trends_request"}
        or p in {"dim_weather_point", "dim_trends_request"}
        for c, _, p, _ in REFERENCES
    )
    assert set(KEYS) == {t.name for t in TABLES}


def test_write_requires_matching_release_before_spark(monkeypatch):
    path = ROOT / "scripts/gold/build_conformed_compact.py"
    spec = importlib.util.spec_from_file_location("compact_cli_guard", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(
        module,
        "prepare",
        lambda root, args: ({"synthetic": True}, {}, {}, {}, {}, {}, None, {}, {}),
    )
    with pytest.raises(ValueError, match="WRITE requires"):
        module.main(["--execute-writes"])
