"""Atomic video grains and memberships on synthetic inputs; no Spark/network."""

import copy
import importlib.util
import re
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

import pytest

from travel_intelligence.gold.conformed_events import build_events
from travel_intelligence.gold.conformed_m1 import build_candidate
from travel_intelligence.gold.conformed_services import build_services
from travel_intelligence.gold.conformed_social import (
    PROVINCE_ROLE,
    build_social,
    latest_observations,
    validate_social,
)
from travel_intelligence.gold.conformed_social_contracts import TABLES

ROOT = Path(__file__).resolve().parents[2]


def load_file(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def fixture():
    e = load_file("social_event_fixture", "tests/unit/test_gold_conformed_events.py")
    _, events, inputs, mapping = e.fixture()
    inputs = copy.deepcopy(inputs)
    build_id = inputs["silver_inputs"]["weather"]["build_id"]
    inputs["silver_inputs"]["tiktok_video"] = {
        "table": "travel.silver_v2.tiktok_video",
        "snapshot_id": "1",
        "build_id": build_id,
    }
    inputs["video_policy"] = "synthetic-new-video-release"
    m2 = load_file(
        "social_service_fixture", "tests/unit/test_gold_conformed_services.py"
    )
    _, services, context, _ = m2.fixture()
    m1 = load_file("social_core_fixture", "tests/unit/test_gold_conformed_m1.py")
    weather, trends, kwargs = m1.fixture()
    kwargs["build_inputs"] = inputs
    base, _ = build_candidate(weather, trends, **kwargs)
    base, _ = build_services(base, services, context=context, build_inputs=inputs)
    base, _ = build_events(base, events, build_inputs=inputs, mapping=mapping)
    text = base["dim_keyword"][0]["keyword_text"]
    stamp = datetime(2020, 6, 3, 23, 30, tzinfo=timezone.utc)
    observations = [
        {
            "observation_id": "a",
            "observed_at_utc": stamp,
            "like_count": 90,
            "reported_comment_count": 5,
            "share_count": 1,
            "view_count": 1000,
        },
        {
            "observation_id": "z",
            "observed_at_utc": stamp,
            "like_count": 0,
            "reported_comment_count": 0,
            "share_count": 0,
            "view_count": None,
        },
    ]
    shared = {
        "keyword_id": "2",
        "keyword_raw": "Fixture query",
        "target_province_raw": "Unknown source target",
        "province_role": PROVINCE_ROLE,
        "evidence_observation_ids": [],
    }
    videos = [
        {
            "video_sk": f"silver-video-{i}",
            "platform": "tiktok",
            "source_video_id": f"native-{i}",
            "silver_build_id": build_id,
            "description": "Synthetic raw caption",
            "author_raw": None,
            "hashtags": ["fixture"],
            "content_url": f"https://fixture.test/video/{i}",
            "posted_date_raw": "2020-06-01",
            "relevance_status": "uncertain" if i == 0 else "irrelevant",
            "source_video_verified": False,
            "bronze_source_row_index": i,
            "bronze_batch_id": "fixture-reviewed-batch",
            "bronze_source_record_id": f"reviewed-record-{i}",
            "observations": copy.deepcopy(observations)
            if i == 0
            else [
                {
                    "observation_id": "only",
                    "observed_at_utc": stamp,
                    "like_count": None,
                    "reported_comment_count": 2,
                    "share_count": 0,
                    "view_count": 100,
                }
            ],
            "keyword_mappings": (
                [
                    {
                        "keyword_id": "1",
                        "keyword_raw": unicodedata.normalize("NFD", text),
                        "target_province_raw": "Bình Dương",
                        "province_role": PROVINCE_ROLE,
                        "evidence_observation_ids": ["a"],
                    },
                    copy.deepcopy(shared),
                ]
                if i == 0
                else [copy.deepcopy(shared)]
            ),
        }
        for i in range(2)
    ]
    return base, videos, inputs, context["province_rules"]


def build(base, videos, inputs, rules):
    return build_social(base, videos, build_inputs=inputs, province_rules=rules)


def test_all_twenty_five_contracts_with_one_release_and_separate_grains():
    base, videos, inputs, rules = fixture()
    tables, report = build(base, videos, inputs, rules)
    assert len(tables) == len(TABLES) == 25
    assert len(tables["dim_video"]) == 2
    assert len(tables["bridge_video_keyword"]) == 3
    assert len(tables["fact_video_observation"]) == 3
    assert tables["dim_geography"] == base["dim_geography"]
    assert report["videos"]["source_relevance_counts_diagnostic_only"] == {
        "uncertain": 1,
        "irrelevant": 1,
    }
    assert report["videos"]["relevance_filter_applied"] is False
    for table in TABLES:
        fields = {
            s.strip().split()[0]
            for s in re.split(r",\s*(?![^()]*\))", table.columns_sql)
        }
        assert all(set(row) == fields for row in tables[table.name]), table.name


def test_nfc_literal_shares_base_keyword_and_preserves_native_ids_on_bridge():
    base, videos, inputs, rules = fixture()
    tables, report = build(base, videos, inputs, rules)
    assert len(tables["dim_keyword"]) == len(base["dim_keyword"]) + 1
    assert report["videos"]["reused_base_keywords"] == 1
    shared = next(
        r for r in tables["bridge_video_keyword"] if r["source_keyword_id"] == "1"
    )
    assert shared["keyword_sk"] == base["dim_keyword"][0]["keyword_sk"]
    assert {r["source_keyword_id"] for r in tables["bridge_video_keyword"]} == {
        "1",
        "2",
    }


def test_latest_selects_one_entire_row_by_timestamp_then_id_not_max_counters():
    tables, _ = build(*fixture())
    latest = latest_observations(tables["fact_video_observation"])
    chosen = next(r for r in latest.values() if r["source_observation_id"] == "z")
    assert chosen["like_count"] == 0 and chosen["view_count"] is None
    assert chosen["counters_valid"] is True
    missing = next(r for r in latest.values() if r["source_observation_id"] == "only")
    assert missing["like_count"] is None and missing["counters_valid"] is False
    assert len(latest) == 2


def test_posted_date_not_inferred_and_observed_date_uses_vietnam_day():
    tables, _ = build(*fixture())
    assert all(
        r["posted_at_utc"] is None
        and r["posted_date_raw"] == "2020-06-01"
        and r["posted_time_status"] == "source_raw_not_parsed"
        for r in tables["dim_video"]
    )
    assert all(
        r["observed_date_sk"] == 20200604 for r in tables["fact_video_observation"]
    )
    assert "geography_sk" not in tables["dim_video"][0]


def test_unmapped_search_target_keeps_membership_with_null_geography():
    tables, report = build(*fixture())
    links = [r for r in tables["bridge_video_keyword"] if r["source_keyword_id"] == "2"]
    assert len(links) == 2 and all(
        r["search_target_geography_sk"] is None for r in links
    )
    assert all(
        r["province_role"] == PROVINCE_ROLE
        and r["geography_mapping_status"] == "unresolved"
        for r in links
    )
    assert report["videos"]["video_location_inferred"] is False


@pytest.mark.parametrize("value", [-1, True, 2**63])
def test_invalid_counters_abort_not_imputed_or_dropped(value):
    base, videos, inputs, rules = fixture()
    videos[0]["observations"][0]["like_count"] = value
    with pytest.raises(ValueError, match="Invalid source counter"):
        build(base, videos, inputs, rules)


def test_missing_time_does_not_fall_back_to_raw_posted_date():
    base, videos, inputs, rules = fixture()
    videos[0]["observations"][0]["observed_at_utc"] = None
    with pytest.raises(ValueError, match="Missing observation time"):
        build(base, videos, inputs, rules)


@pytest.mark.parametrize("kind", ["duplicate", "evidence", "role", "labels"])
def test_invalid_memberships_require_review(kind):
    base, videos, inputs, rules = fixture()
    link = videos[0]["keyword_mappings"][0]
    if kind == "duplicate":
        videos[0]["keyword_mappings"].append(copy.deepcopy(link))
    elif kind == "evidence":
        link["evidence_observation_ids"] = ["only"]
    elif kind == "role":
        link["province_role"] = "verified_video_location"
    else:
        videos[1]["keyword_mappings"][0]["keyword_raw"] = "Conflicting literal"
    with pytest.raises(ValueError):
        build(base, videos, inputs, rules)


def test_order_independence_and_no_mutation_of_base_tables():
    base, videos, inputs, rules = fixture()
    before = copy.deepcopy(base)
    _, first = build(base, videos, inputs, rules)
    shuffled = copy.deepcopy(list(reversed(videos)))
    for row in shuffled:
        row["observations"].reverse()
        row["keyword_mappings"].reverse()
    _, second = build(base, shuffled, inputs, rules)
    assert first["table_content_fingerprints"] == second["table_content_fingerprints"]
    assert before == base


def test_broken_fk_or_counter_completeness_is_rejected():
    tables, _ = build(*fixture())
    release = tables["dim_video"][0]["release_id"]
    broken = copy.deepcopy(tables)
    broken["bridge_video_keyword"][0]["keyword_sk"] = "missing-keyword"
    with pytest.raises(ValueError, match="Orphan FK"):
        validate_social(broken, release)
    tables["fact_video_observation"][0]["counters_valid"] = not tables[
        "fact_video_observation"
    ][0]["counters_valid"]
    with pytest.raises(ValueError, match="Inconsistent observation"):
        validate_social(tables, release)


def test_write_guard_precedes_spark(monkeypatch):
    cli = load_file(
        "conformed_social_cli_fixture", "scripts/gold/build_conformed_social.py"
    )
    monkeypatch.setattr(
        cli,
        "prepare",
        lambda root, args: ({"synthetic": True}, {}, {}, {}, {}, {}, None, {}, {}),
    )
    with pytest.raises(ValueError, match="WRITE requires"):
        cli.main(["--execute-writes"])
