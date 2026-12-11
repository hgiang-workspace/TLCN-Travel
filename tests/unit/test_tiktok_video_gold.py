from copy import deepcopy
from datetime import datetime

import pytest

from travel_intelligence.gold.tiktok_video import project_videos

PINS = {"silver_build": "silver-build", "silver_snapshot": 1234}


def sample():
    obs = dict(
        observation_id="old",
        observed_at_utc=datetime(2026, 11, 1),
        observed_at_raw="2026-11-01T00:00:00Z",
        like_count=100,
        reported_comment_count=5,
        share_count=3,
        view_count=None,
    )
    return dict(
        platform="tiktok",
        source_video_id="1",
        video_sk="v1",
        silver_build_id=PINS["silver_build"],
        relevance_status="uncertain",
        source_video_verified=False,
        observations=[obs],
        description="caption",
        content_url="https://www.tiktok.com/@a/video/1",
        review_basis="description",
        review_note="not verified",
        bronze_source_record_id="source",
        bronze_batch_id="batch",
        keyword_mappings=[
            dict(
                keyword_id="k1",
                keyword_raw="keyword",
                target_province_raw="province",
                province_role="search_target_not_verified_video_location",
            )
        ],
    )


def test_latest_whole_observation_preserves_missing_not_sum_or_fill():
    row = sample()
    row["observations"].append(
        dict(
            row["observations"][0],
            observation_id="new",
            observed_at_utc=datetime(2026, 11, 2),
            like_count=2,
            share_count=None,
        )
    )
    facts, bridge, labels = project_videos([row], "build", **PINS)
    assert facts[0]["like_count"] == 2
    assert facts[0]["share_count"] is None
    assert facts[0]["total_engagement"] is None
    assert facts[0]["observation_id"] == "new"
    assert labels == {"uncertain": 1}
    assert len(bridge) == 1
    for item in (*facts, *bridge):
        assert item["silver_build_id"] == PINS["silver_build"]
        assert item["silver_video_snapshot"] == PINS["silver_snapshot"]


def test_equal_timestamp_tie_is_deterministic_and_real_zero_remains_zero():
    row = sample()
    row["observations"].append(
        dict(
            row["observations"][0],
            observation_id="z",
            like_count=0,
            reported_comment_count=0,
            share_count=0,
        )
    )
    first = project_videos([row], "build", **PINS)
    row["observations"].reverse()
    assert project_videos([row], "build", **PINS) == first
    assert first[0][0]["total_engagement"] == 0


def test_preserves_keywords_without_multiplying_video_and_does_not_promote_label():
    row = sample()
    row["keyword_mappings"].append(dict(row["keyword_mappings"][0], keyword_id="k2"))
    facts, links, _ = project_videos([row], "build", **PINS)
    assert len(facts) == 1 and len(links) == 2
    assert facts[0]["relevance_status"] == "uncertain"
    assert facts[0]["source_video_verified"] is False


@pytest.mark.parametrize("field,value", [("like_count", -1), ("share_count", True)])
def test_invalid_counters_rejected(field, value):
    row = sample()
    row["observations"][0][field] = value
    with pytest.raises(ValueError, match="counter"):
        project_videos([row], "build", **PINS)


def test_duplicate_video_rejected():
    row = sample()
    with pytest.raises(ValueError, match="video identity"):
        project_videos([row, deepcopy(row)], "build", **PINS)


def test_video_from_different_silver_build_is_rejected():
    row = dict(sample(), silver_build_id="different-build")
    with pytest.raises(ValueError, match="Unexpected Silver build"):
        project_videos([row], "build", **PINS)
