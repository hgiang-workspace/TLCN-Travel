from fastapi import FastAPI
from fastapi.testclient import TestClient

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.routes.social import (
    BUILD_ID,
    FACT_SNAPSHOT,
    KEYWORD_SNAPSHOT,
    router,
)


class Database:
    def __init__(self):
        self.calls = []
        self.fail = False

    def fetch_all(self, sql, parameters):
        if self.fail:
            raise GoldReadinessError("unavailable")
        self.calls.append((sql, parameters))
        if "AS total_videos" in sql:
            return [
                dict(
                    total_videos=350,
                    complete_engagement_videos=300,
                    complete_engagement_sum=100,
                )
            ]
        return []


def client():
    app = FastAPI()
    app.include_router(router)
    db = Database()
    app.state.database = db
    return TestClient(app), db


def test_default_relevant_and_paired_reviewed_snapshots():
    http, db = client()
    response = http.get("/api/v1/social/videos")
    assert response.status_code == 200
    body = response.json()
    assert body["release_video_count"] == 3089
    assert body["relevance_filter"] == "relevant"
    assert body["gold_build_id"] == BUILD_ID
    assert body["summary"]["total_videos"] == 350
    for sql, params in db.calls:
        assert params[:6] == [
            FACT_SNAPSHOT,
            BUILD_ID,
            "relevant",
            "relevant",
            KEYWORD_SNAPSHOT,
            BUILD_ID,
        ]
        assert "fact_social_video_reviewed" in sql
        assert "SELECT DISTINCT platform, source_video_id, keyword" in sql


def test_keyword_filters_are_parameters_and_not_interpolated():
    http, db = client()
    keyword = "x' OR 1=1 --"
    response = http.get(
        "/api/v1/social/videos", params={"keyword": keyword, "relevance": "all"}
    )
    assert response.status_code == 200
    assert response.json()["relevance_filter"] == "all"
    for sql, params in db.calls:
        assert keyword not in sql
        assert params[6] == keyword
        assert params[2:4] == ["all", "all"]


def test_keywords_use_same_release_and_label_scope():
    http, db = client()
    response = http.get("/api/v1/social/keywords", params={"relevance": "uncertain"})
    assert response.status_code == 200
    assert db.calls[0][1][2:4] == ["uncertain", "uncertain"]
    assert "JOIN videos" in db.calls[0][0]


def test_invalid_relevance_is_rejected_without_query():
    http, db = client()
    assert http.get("/api/v1/social/videos?relevance=fake").status_code == 422
    assert http.get("/api/v1/social/keywords?relevance=fake").status_code == 422
    assert not db.calls


def test_gold_readiness_failure_is_reported_as_503():
    http, db = client()
    db.fail = True
    assert http.get("/api/v1/social/videos").status_code == 503
