"""Aggregation contracts: full cohorts, distinct identities and missing counters."""

import json

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.routes.social import router
from travel_intelligence.api.tiktok_dashboard import (
    aggregate_videos,
    rank_terms,
    select_phrases,
)


def video(key, likes=0, comments=0, shares=0, keyword="biển", province="Huế"):
    return {
        "source_video_id": str(key),
        "like_count": likes,
        "comment_count_reported": comments,
        "share_count": shares,
        "description": "Nguồn thật trong kiểm thử",
        "source_url": None,
        "keyword": keyword,
        "target_province_raw": province,
    }


def test_full_median_and_kpis_do_not_depend_on_detail_page():
    rows = [video(i, i, i * 2, i * 3) for i in range(201)]
    rows += [dict(row) for row in rows]  # Duplicate membership must not inflate.
    first = aggregate_videos(rows, "", "", 0, 20)
    last = aggregate_videos(rows, "", "", 200, 20)
    assert first["summary"] == last["summary"]
    assert first["groups"] == last["groups"]
    assert first["summary"]["video_count"] == 201
    assert first["summary"]["like_count"] == sum(range(201))
    assert first["groups"][0]["total_interactions"] == 6 * sum(range(201))
    assert first["groups"][0]["median_likes"] == 100
    assert first["groups"][0]["median_comments"] == 200
    assert len(first["details"]) == 20 and len(last["details"]) == 1


def test_zero_is_valid_null_negative_and_nonfinite_are_not_zero():
    rows = [video(i) for i in range(3)] + [
        video(3, None),
        video(4, -1),
        video(5, float("inf")),
    ]
    result = aggregate_videos(rows, "", "", 0, 20)
    assert result["groups"][0]["valid_video_count"] == 3
    assert result["groups"][0]["median_likes"] == 0
    assert result["summary"]["like_count"] == 0
    assert result["summary"]["like_count_known_videos"] == 3
    nulls = aggregate_videos([video(1, None, None, None)], "", "", 0, 20)
    assert nulls["summary"]["like_count"] is None
    assert nulls["groups"] == []


def test_median_uses_complete_video_cohort_and_exact_even_middle():
    rows = [
        video(1, 2, 20, 4),
        video(2, 4, 30, 6),
        video(3, 8, 40, 10),
        video(4, 100, 50, 20),
        video(5, 1000, None, 100),
    ]
    group = aggregate_videos(rows, "", "", 0, 20)["groups"][0]
    assert group["median_likes"] == 6
    assert group["median_shares"] == 8
    assert group["median_comments"] == 35
    assert group["total_video_count"] == 5
    assert group["like_count"] == 1114
    assert group["comment_count_reported"] == 140
    assert group["comment_count_reported_known_videos"] == 4
    assert group["share_count"] == 140
    assert group["total_interactions"] == 1394


def test_province_keyword_cross_filter_keeps_all_bubbles_and_dedups_total():
    rows = [video(i, i) for i in range(3)]
    rows += [video(i, i, keyword="ẩm thực") for i in range(3)]
    rows += [video(i + 3, 10, keyword="núi", province="Đà Nẵng") for i in range(3)]
    whole = aggregate_videos(rows, "", "", 0, 20)
    assert whole["summary"]["video_count"] == 6
    selected = aggregate_videos(rows, "Huế", "biển", 0, 20)
    assert selected["summary"]["video_count"] == 3
    assert {g["keyword"] for g in selected["groups"]} == {"biển", "ẩm thực"}
    assert selected["keywords"] == ["biển", "ẩm thực"]
    assert aggregate_videos(rows, "không tồn tại", "", 0, 20)["groups"] == []
    assert aggregate_videos([], "", "", 0, 20)["summary"]["video_count"] == 0


def term(text, count=10, videos=3):
    return {
        "term": text,
        "comment_count": count,
        "video_count": videos,
        "topic_codes": ["experience"],
        "evidence_json": json.dumps(
            [{"comment_sk": "c1", "comment_text": "Bình luận mẫu", "content_url": None}]
        ),
    }


def test_terms_filter_fillers_keep_negation_and_use_actual_mention_count():
    rows = [
        term("nha", 999),
        term("haha", 999),
        term("là", 999),
        term("không đẹp"),
        term("cảnh đẹp"),
        term("đẹp"),
    ]
    ranked = rank_terms(rows, 100, 1, 2, "all", 25)
    assert {r["term"] for r in ranked} == {"không đẹp", "cảnh đẹp", "đẹp"}
    assert ranked[-1]["term"] == "đẹp"
    assert ranked[0]["comment_count"] == 10
    assert ranked[0]["comment_share"] == 0.1
    assert ranked[0]["evidence_sample"][0]["comment_text"] == "Bình luận mẫu"
    assert rank_terms(rows, None, 1, 1, "all", 25)[0]["comment_share"] is None
    assert rank_terms(rows, 100, 11, 1, "food", 25) == []


def test_province_phrases_tfidf_before_limit_preserves_counts():
    rows = [
        term("đẹp", 100),
        term("đồ ăn", 50),
        term("tam cốc", 9),
        term("ninh binh", 80),
        term("cảm ơn", 20),
        term("không đẹp", 4),
    ]
    df = {r["term"]: 1 for r in rows}
    df["đồ ăn"] = 29
    phrases = select_phrases(rows, "Ninh Bình", df, 31)
    assert [r["term"] for r in phrases] == ["tam cốc", "không đẹp", "đồ ăn"]
    top = rank_terms(phrases, 100, 1, 1, "all", 1, presorted=True)[0]
    assert top["comment_share"] == 0.09
    assert top["video_count"] == 3
    assert select_phrases(rows, "", {}, 0)[0]["term"] == "ninh binh"
    assert select_phrases(rows, "Ninh Bình", {}, 0) == []


def test_phrase_quality_across_provinces_preserves_place_names_and_negations():
    keep = {
        "Phong Nha",
        "Nha Trang",
        "Y Tý",
        "Lăng Bác",
        "ô tô",
        "không mất phí",
        "không ngon",
        "không đáng tiền",
        "Trà Sư",
        "Sa Đéc",
    }
    noise = {
        "không mn",
        "KHÔNG CJ",
        "e hỏi",
        "không shop",
        "ngon nha",
        "đồ ăn ở",
        "chưa đk",
        "không nhỉ",
        "đồ ăn theo",
        "mặc dù",
        "and the",
        "bao h",
    }
    rows = [term(value) for value in keep | noise]
    df = dict.fromkeys(keep | noise, 2)
    for province in ("", "Đồng Tháp", "Hà Nội", "An Giang"):
        result = select_phrases(rows, province, df, 31)
        assert {r["term"] for r in result} == keep


def test_sparse_phrases_need_local_context_and_noise_is_excluded():
    def sparse(text):
        return {
            **term(text, 3, 1),
            "topic_codes": ["unclassified"],
            "evidence_json": json.dumps(
                [{"comment_text": "Phường Cao Lãnh là quê tôi"}]
            ),
        }

    rows = [
        sparse("cao lãnh"),
        sparse("quê tôi"),
        sparse("co bit"),
        sparse("nhà gái"),
        term("cáp quang quang"),
        term("viễn thông"),
        term("giá vé", 1, 1),
        {**term("sa nhiên", 2, 2), "topic_codes": ["unclassified"]},
    ]
    selected = select_phrases(rows, "", {}, 0)
    assert {r["term"] for r in selected} == {"cao lãnh", "sa nhiên", "giá vé"}


def test_display_prefers_accented_variant_after_filters_without_merging_counts():
    rows = [term("trang an", 9, 4), term("tràng an", 6, 2)]
    shown = rank_terms(rows, 100, 1, 2, "all", 1, presorted=True)
    assert [(r["term"], r["comment_count"]) for r in shown] == [("tràng an", 6)]
    assert (
        rank_terms(rows, 100, 1, 3, "all", 1, presorted=True)[0]["term"] == "trang an"
    )


class Database:
    def __init__(self):
        self.calls = []
        self.fail = False

    def fetch_all(self, sql, parameters):
        self.calls.append((sql, parameters))
        if self.fail:
            raise GoldReadinessError("offline")
        return [video(i, i) for i in range(3)]


def client():
    app = FastAPI()
    app.include_router(router)
    app.state.database = Database()
    return TestClient(app), app.state.database


def test_api_aggregates_unpaginated_pinned_query_and_validates_parameters():
    http, db = client()
    response = http.get("/api/v1/social/dashboard", params={"limit": 1})
    assert response.status_code == 200
    assert len(response.json()["details"]) == 1
    assert response.json()["summary"]["video_count"] == 3
    sql, params = db.calls[0]
    assert "LIMIT" not in sql and "OFFSET" not in sql
    assert sql.count("FOR VERSION AS OF ?") == 2
    assert "row_number()" in sql and "SELECT DISTINCT" in sql
    assert len(params) == 4
    assert http.get("/api/v1/social/dashboard?limit=0").status_code == 422
    assert http.get("/api/v1/social/dashboard?offset=-1").status_code == 422
    assert http.get("/api/v1/social/dashboard/terms?topic=bad").status_code == 422


def test_api_does_not_interpolate_filter_or_infer_geography():
    http, db = client()
    province = "x' OR 1=1 --"
    response = http.get("/api/v1/social/dashboard", params={"province": province})
    assert response.status_code == 200
    assert response.json()["summary"]["video_count"] == 0
    assert province not in db.calls[0][0]


def test_missing_release_returns_short_error():
    http, db = client()
    db.fail = True
    assert http.get("/api/v1/social/dashboard").status_code == 503
    assert http.get("/api/v1/social/dashboard/terms").status_code == 503


@pytest.mark.parametrize("size", [0, 1, 2])
def test_sparse_groups_never_enter_bubble_cohort(size):
    assert (
        aggregate_videos([video(i) for i in range(size)], "", "", 0, 20)["groups"] == []
    )


class TermService:
    def base(self):
        return (
            " FROM travel.gold_v2.tiktok_term_explorer "
            "FOR VERSION AS OF ? WHERE gold_build_id = ? ",
            [123, "pinned"],
        )


class TermDatabase:
    def __init__(self, multiple=False, mismatch=False):
        self.calls = []
        self.multiple = multiple
        self.mismatch = mismatch

    def fetch_all(self, sql, params):
        self.calls.append((sql, params))
        if "arbitrary(silver_build_id)" in sql:
            return [{"n": 100, "silver_build_id": "silver", "comment_snapshot_id": 123}]
        if "SELECT DISTINCT silver_build_id" in sql:
            return [
                {
                    "silver_build_id": "other" if self.mismatch else "silver",
                    "comment_snapshot_id": "123",
                }
            ]
        if "SELECT group_id" in sql:
            return [
                {"group_id": str(i), "n": 50} for i in range(2 if self.multiple else 1)
            ]
        if "GROUPING SETS" in sql:
            assert params == [123, "pinned"]
            assert "scope_type = 'province'" in sql
            return [{"term": None, "df": 31}, {"term": "cảnh đẹp", "df": 4}]
        return [term("cảnh đẹp")]


@pytest.mark.parametrize(
    "province,keyword", [("", ""), ("Huế", ""), ("", "biển"), ("Huế", "biển")]
)
def test_term_api_pins_filters_and_dedups_per_video_before_sum(province, keyword):
    app = FastAPI()
    app.include_router(router)
    app.state.comment_explorer = TermService()
    app.state.database = TermDatabase()
    response = TestClient(app).get(
        "/api/v1/social/dashboard/terms",
        params={
            "province": province,
            "keyword": keyword,
        },
    )
    assert response.status_code == 200
    denominator = 50 if province or keyword else 100
    assert response.json()["total_comment_count"] == denominator
    assert response.json()["items"][0]["comment_share"] == 10 / denominator
    sql, params = next(
        call for call in app.state.database.calls if "WITH candidates" in call[0]
    )
    assert "PARTITION BY term, video_sk" in sql and "WHERE rn = 1" in sql
    assert params[:2] == [123, "pinned"]
    if province:
        assert province in params and province not in sql
    if keyword:
        assert keyword in params and keyword not in sql


def test_overlapping_keyword_groups_withhold_unknown_denominator():
    app = FastAPI()
    app.include_router(router)
    app.state.comment_explorer = TermService()
    app.state.database = TermDatabase(multiple=True)
    body = TestClient(app).get("/api/v1/social/dashboard/terms?keyword=biển").json()
    assert body["total_comment_count"] is None
    assert body["items"][0]["comment_share"] is None


def test_mismatched_comment_lineage_fails_closed():
    app = FastAPI()
    app.include_router(router)
    app.state.comment_explorer = TermService()
    app.state.database = TermDatabase(mismatch=True)
    assert TestClient(app).get("/api/v1/social/dashboard/terms").status_code == 503
