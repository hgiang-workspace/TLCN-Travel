"""Opt-in, read-only checks against the existing pinned Gold releases."""

import os
from dataclasses import replace
from statistics import median

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from travel_intelligence.api.comment_explorer import CommentExplorer
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.api.routes.social import (
    BUILD_ID,
    FACT_SNAPSHOT,
    router,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_TIKTOK_DASHBOARD_INTEGRATION") != "1",
    reason="Opt-in read-only Trino integration",
)


@pytest.fixture(scope="module")
def real():
    app = FastAPI()
    app.include_router(router)
    settings = replace(
        ApiSettings.from_env(),
        trino_host=os.getenv("TRINO_HOST", "127.0.0.1"),
        trino_port=int(os.getenv("TRINO_PORT", "8080")),
        trino_request_timeout_seconds=60,
    )
    app.state.database = TrinoDatabase(settings)
    app.state.comment_explorer = CommentExplorer(
        app.state.database, "configs/serving/comment_explorer.json"
    )
    return TestClient(app), app.state.database


def test_kpis_match_independent_gold_query(real):
    http, db = real
    response = http.get("/api/v1/social/dashboard", params={"limit": 1})
    assert response.status_code == 200, response.text
    body = response.json()
    raw = db.fetch_all(
        "SELECT source_video_id, like_count, comment_count_reported, share_count "
        "FROM travel.gold_v2.fact_social_video_reviewed FOR VERSION AS OF ? "
        "WHERE gold_build_id = ?",
        [FACT_SNAPSHOT, BUILD_ID],
    )
    unique = {row["source_video_id"]: row for row in raw}
    assert body["summary"]["video_count"] == len(unique)
    for key in ("like_count", "comment_count_reported", "share_count"):
        assert body["summary"][key] == sum(
            row[key] for row in unique.values() if row[key] is not None
        )
    assert len(body["details"]) == 1
    assert body["groups"] and body["provinces"]
    print("Real TikTok:", body["summary"], "groups:", len(body["groups"]))


def test_medians_match_all_pages_of_existing_api(real):
    http, _ = real
    national = http.get("/api/v1/social/dashboard").json()
    group = national["groups"][0]
    rows = []
    offset = 0
    while True:
        page = http.get(
            "/api/v1/social/videos",
            params={
                "keyword": group["keyword"],
                "relevance": "all",
                "limit": 100,
                "offset": offset,
            },
        )
        assert page.status_code == 200, page.text
        rows.extend(page.json()["items"])
        offset += 100
        if offset >= page.json()["summary"]["total_videos"]:
            break
    complete = [
        row
        for row in {r["source_video_id"]: r for r in rows}.values()
        if all(
            row[k] is not None and row[k] >= 0
            for k in ("like_count", "share_count", "comment_count_reported")
        )
    ]
    assert len(complete) == group["valid_video_count"]
    assert median(r["like_count"] for r in complete) == group["median_likes"]
    assert median(r["share_count"] for r in complete) == group["median_shares"]
    assert (
        median(r["comment_count_reported"] for r in complete)
        == group["median_comments"]
    )


def test_national_terms_and_filtered_group_match_published_counts(real):
    http, db = real
    response = http.get("/api/v1/social/dashboard/terms")
    assert response.status_code == 200, response.text
    body = response.json()
    assert len(body["items"]) == 25
    global_terms = http.get(
        "/api/v1/social/comment-terms",
        params={
            "limit": 200,
            "min_comments": 1,
        },
    ).json()
    assert body["total_comment_count"] == global_terms["total_comment_count"]
    global_lookup = {r["term"]: r for r in global_terms["items"]}
    for term in body["items"]:
        assert 0 < term["comment_share"] <= 1
        assert term["evidence_sample"]
        if term["term"] in global_lookup:
            assert term["comment_count"] == global_lookup[term["term"]]["comment_count"]
            assert term["video_count"] == global_lookup[term["term"]]["video_count"]
    groups = http.get("/api/v1/social/comment-term-groups").json()["items"]
    group = next(g for g in groups if g["scope_type"] == "keyword")
    filtered = http.get(
        "/api/v1/social/dashboard/terms",
        params={
            "province": group["target_province_raw"],
            "keyword": group["keyword_raw"],
        },
    )
    assert filtered.status_code == 200, filtered.text
    assert filtered.json()["total_comment_count"] == group["total_comment_count"]
    for term in filtered.json()["items"]:
        assert (
            term["comment_share"]
            == term["comment_count"] / group["total_comment_count"]
        )
    print(
        "Real comments:",
        body["total_comment_count"],
        "visible terms:",
        len(body["items"]),
    )
