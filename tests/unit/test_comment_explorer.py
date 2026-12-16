"""Term/video grain, conservative topics, comparison scope and concentration."""

import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from travel_intelligence.api.comment_explorer import CommentExplorer, compare_terms
from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.routes.comment_explorer import router
from travel_intelligence.gold.comment_explorer import classify_term, project_term_videos

RULES = json.loads(
    Path("configs/models/comment_topics_v1.json").read_text(encoding="utf-8")
)


def test_topics_keep_unknown_and_do_not_match_substrings():
    assert classify_term("đẹp", RULES) == ["unclassified"]
    assert classify_term("giá xe khách", RULES) == ["cost", "transport"]
    assert classify_term("PHÒNG", RULES) == ["stay"]
    assert classify_term("giáo viên", RULES) == ["unclassified"]


def test_projection_counts_each_comment_once_per_term_and_video():
    videos = [{"video_sk": v, "content_url": None} for v in ("v1", "v2")]
    comments = [
        {"comment_sk": str(i), "video_sk": v, "comment_text": "giá giá"}
        for i, v in enumerate(("v1", "v1", "v2"))
    ]
    group = ("Huế", None, None)
    grouped = {
        "group_comments": {group: {"0", "1", "2"}},
        "group_videos": {group: {"v1", "v2"}},
    }
    rows = project_term_videos(
        videos, comments, grouped, lambda s: {"giá"}, RULES, set()
    )
    assert sorted(r["comment_count"] for r in rows) == [1, 2]
    assert all(r["total_comment_count"] == 3 for r in rows)
    assert all(r["content_url"] is None for r in rows)
    assert sum(len(r["evidence_sample"]) for r in rows) == 3
    with pytest.raises(ValueError, match="Duplicate"):
        project_term_videos(
            videos, comments + [comments[0]], grouped, set, RULES, set()
        )


def groups():
    return [
        {"group_id": "A", "total_comment_count": 100, "total_video_count": 10},
        {"group_id": "B", "total_comment_count": 10, "total_video_count": 4},
    ]


def row(group, term, count, videos=1, topics=None):
    return {
        "group_id": group,
        "term_sk": group + term,
        "term": term,
        "comment_count": count,
        "video_count": videos,
        "topic_codes": topics or ["unclassified"],
        "evidence_json": "[]",
    }


def test_comparison_keeps_below_threshold_other_side_and_true_absence():
    rows = [
        row("A", "giá", 20, 2, ["cost"]),
        row("B", "giá", 1, 1, ["cost"]),
        row("A", "khác", 3),
        row("B", "riêng B", 5),
    ]
    result = compare_terms(rows, groups(), "share", "all", 3, 1, "")
    assert result["matching_term_count"] == 3
    assert result["items"][0]["term"] == "riêng B"
    assert result["items"][0]["sides"][0]["comment_count"] == 0
    all_items = compare_terms(rows, groups(), "share", "cost", 3, 50, "")
    item = all_items["items"][0]
    assert item["sides"][1]["comment_count"] == 1
    assert item["delta_percentage_points"] == pytest.approx(10)


def test_equal_share_across_unequal_groups_uses_equal_weight():
    result = compare_terms(
        [row("A", "x", 10), row("B", "x", 1)], groups(), "share", "all", 1, 30, ""
    )
    assert result["items"][0]["values"] == [0.1, 0.1]
    assert result["items"][0]["delta_percentage_points"] == 0


def test_invalid_counts_raise_instead_of_rendering_fabricated_percentages():
    with pytest.raises(GoldReadinessError):
        compare_terms([row("A", "x", 101)], groups(), "comments", "all", 1, 30, "")


def test_video_concentration_accounts_for_videos_outside_limit():
    service = object.__new__(CommentExplorer)
    service.groups = lambda ids: groups()[:1]
    service.base = lambda: (" FROM fixture WHERE build=?", ["fixture"])
    service.metadata = lambda: {}
    service.database = SimpleNamespace(
        fetch_all=lambda sql, params: [
            {
                "video_sk": str(i),
                "content_url": None,
                "comment_count": count,
                "term": "x",
            }
            for i, count in enumerate((5, 3, 2))
        ]
    )
    result = service.videos("A", "term", 1)
    assert result["top_video_share"] == 0.5
    assert result["top_five_share"] == 1
    assert result["remaining_comment_count"] == 5
    assert result["remaining_video_count"] == 2


def test_additive_api_validates_groups_and_parameters_without_db():
    app = FastAPI()
    app.include_router(router)
    client = TestClient(app)
    key = "sha256:" + "a" * 64
    assert (
        client.get(
            "/api/v1/social/comment-explorer", params={"group_a": key}
        ).status_code
        == 503
    )
    assert (
        client.get(
            "/api/v1/social/comment-explorer", params={"group_a": key, "group_b": key}
        ).status_code
        == 422
    )
    assert (
        client.get(
            "/api/v1/social/comment-explorer", params={"group_a": "bad"}
        ).status_code
        == 422
    )
