"""Read-only TikTok APIs pinned to verified reviewed-video and province releases."""

import json
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.tiktok_dashboard import router as dashboard_router

router = APIRouter(prefix="/api/v1/social", tags=["social"])
router.include_router(dashboard_router)
COMMENT_TERMS_BUILD = "sha256:85c20ee94b0c317000c29f01005c96177e98dbea990d51c1d8883b0f55ca569b"
COMMENT_TERMS_SNAPSHOT = 1608821104759608068
GROUP_TERMS_BUILD = "sha256:db34bced58e5a3a567db780d232c2f4a36d11a13e2a7cc3aea6609e6e4f2400a"
GROUP_TERMS_SNAPSHOT = 5378617809735514464
GROUP_TERMS_BASE = """
    FROM travel.gold_v2.fact_tiktok_group_comment_term
    FOR VERSION AS OF ? WHERE gold_build_id = ?
"""
# Previous paired release retained in unchanged old Gold tables for rollback:
# build 00bc042322f093962780d4b636bbb80800b5e668930670a02d283dc0d8869511
# fact 161382255738944333; keyword 8678743237351445728.
BUILD_ID = "sha256:e0b6659a657fcc921495949cee310da26b7a09ee7ef2ed3eda0074eea714b571"
FACT_SNAPSHOT = 3294875842119907297
KEYWORD_SNAPSHOT = 7908411399687850460
Relevance = Literal["relevant", "uncertain", "irrelevant", "unreviewed", "all"]
BASE = """
WITH videos AS (
    SELECT * FROM travel.gold_v2.fact_social_video_reviewed
    FOR VERSION AS OF ? WHERE gold_build_id = ?
      AND (? = 'all' OR relevance_status = ?)
), keywords AS (
    SELECT DISTINCT platform, source_video_id, keyword
    FROM travel.gold_v2.bridge_social_video_keyword_reviewed
    FOR VERSION AS OF ? WHERE gold_build_id = ?
)
"""


def fetch(request, sql, parameters):
    try:
        return request.app.state.database.fetch_all(sql, parameters)
    except GoldReadinessError as exc:
        raise HTTPException(
            status_code=503, detail="TikTok Gold hiện chưa truy cập được"
        ) from exc


def _video_parameters(relevance: Relevance):
    return [FACT_SNAPSHOT, BUILD_ID, relevance, relevance, KEYWORD_SNAPSHOT, BUILD_ID]


def _group_terms_release():
    return {
        "gold_build_id": GROUP_TERMS_BUILD,
        "gold_snapshot_id": str(GROUP_TERMS_SNAPSHOT),
        "scope": "all_collected_video_comments; source_search_target_not_verified_place",
        "counting_basis": "distinct_comment_key_per_term_per_group",
        "evidence_scope": "at_most_two_deterministic_examples_not_all_matches",
        "note": "Province totals deduplicate across keywords. Terms are mentions, not sentiment or verified attraction attributes.",
    }


@router.get("/video-comment-samples")
def get_video_comment_samples(
    request: Request,
    source_video_id: str = Query(pattern=r"^[0-9]{1,30}$"),
    q: str = Query(default="", max_length=100),
    limit: int = Query(default=20, ge=1, le=50),
):
    """Read only existing Gold term-evidence samples, never claim all comments."""
    sql = """
        WITH samples AS (
            SELECT e.comment_sk, e.video_sk, e.comment_text, e.content_url
            FROM travel.gold_v2.fact_tiktok_group_comment_term
            FOR VERSION AS OF ? f
            CROSS JOIN UNNEST(f.evidence_sample)
                AS e(comment_sk, video_sk, comment_text, content_url)
            WHERE f.gold_build_id = ?
              AND regexp_extract(e.content_url, '/video/([0-9]+)', 1) = ?
              AND strpos(lower(e.comment_text), lower(?)) > 0
            GROUP BY e.comment_sk, e.video_sk, e.comment_text, e.content_url
        )
        SELECT comment_sk, video_sk, comment_text, content_url,
               count(*) OVER () AS matching_sample_count
        FROM samples ORDER BY comment_sk LIMIT ?
    """
    rows = fetch(request, sql, [GROUP_TERMS_SNAPSHOT, GROUP_TERMS_BUILD, source_video_id, q.strip(), limit])
    total = int(rows[0]["matching_sample_count"]) if rows else 0
    return {
        "items": [{key: value for key, value in row.items() if key != "matching_sample_count"} for row in rows],
        "source_video_id": source_video_id,
        "matching_sample_count": total, "limit": limit, "q": q.strip(),
        **_group_terms_release(),
        "evidence_scope": "stored_term_evidence_samples_only_not_all_video_comments",
    }


@router.get("/comment-term-groups")
def get_comment_term_groups(request: Request):
    rows = fetch(request, """
        SELECT group_id, scope_type, target_province_raw, keyword_id, keyword_raw,
               max(total_comment_count) AS total_comment_count,
               max(total_video_count) AS total_video_count,
               count_if(cloud_eligible) AS eligible_term_count
    """ + GROUP_TERMS_BASE + """
        GROUP BY group_id, scope_type, target_province_raw, keyword_id, keyword_raw
        HAVING count_if(cloud_eligible) > 0
        ORDER BY target_province_raw, scope_type, keyword_raw, group_id
    """, [GROUP_TERMS_SNAPSHOT, GROUP_TERMS_BUILD])
    if not rows:
        raise HTTPException(status_code=503, detail="Grouped comment-term release unavailable")
    return {
        "items": rows,
        "group_count": len(rows),
        "province_count": len({row["target_province_raw"] for row in rows}),
        **_group_terms_release(),
    }


@router.get("/group-comment-terms")
def get_group_comment_terms(
    request: Request,
    group_id: str = Query(pattern=r"^sha256:[0-9a-f]{64}$"),
    limit: int = Query(default=20, ge=1, le=100),
    min_comments: int = Query(default=1, ge=1, le=13241),
):
    parameters = [GROUP_TERMS_SNAPSHOT, GROUP_TERMS_BUILD, group_id]
    base = GROUP_TERMS_BASE + " AND group_id = ?"
    summaries = fetch(request, """
        SELECT group_id, scope_type, target_province_raw, keyword_id, keyword_raw,
               max(total_comment_count) AS total_comment_count,
               max(total_video_count) AS total_video_count,
               count_if(cloud_eligible AND comment_count >= ?) AS eligible_term_count
    """ + base + """
        GROUP BY group_id, scope_type, target_province_raw, keyword_id, keyword_raw
    """, [min_comments, *parameters])
    if not summaries:
        raise HTTPException(status_code=404, detail="Unknown comment-term group")
    rows = fetch(request, """
        SELECT term_sk, term, comment_count, video_count,
               CAST(comment_count AS double) / total_comment_count AS comment_share,
               json_format(CAST(transform(evidence_sample, e -> map(
                   ARRAY['comment_sk', 'video_sk', 'comment_text', 'content_url'],
                   ARRAY[e.comment_sk, e.video_sk, e.comment_text, e.content_url]
               )) AS JSON)) AS evidence_json
    """ + base + """
        AND cloud_eligible = true AND comment_count >= ?
        ORDER BY comment_count DESC, term ASC LIMIT ?
    """, [*parameters, min_comments, limit])
    items = []
    for row in rows:
        item = dict(row)
        item["evidence_sample"] = json.loads(item.pop("evidence_json"))
        items.append(item)
    return {
        "items": items, "item_count": len(items), "group": summaries[0],
        "limit": limit, "min_comments": min_comments,
        **_group_terms_release(),
    }


@router.get("/comment-terms")
def get_comment_terms(
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    min_comments: int = Query(default=3, ge=1, le=13241),
):
    """Return cloud-eligible frequencies; all collected comments, no relevance filter."""
    parameters = [COMMENT_TERMS_SNAPSHOT, COMMENT_TERMS_BUILD, min_comments]
    base = """
        FROM travel.gold_v2.fact_tiktok_comment_term
        FOR VERSION AS OF ?
        WHERE gold_build_id = ? AND cloud_eligible = true
          AND comment_count >= ?
    """
    summary = fetch(request, """
        SELECT count(*) AS eligible_term_count,
               max(total_comment_count) AS total_comment_count
    """ + base, parameters)
    if not summary or not summary[0]["eligible_term_count"]:
        raise HTTPException(status_code=503, detail="Comment-term Gold release is empty")
    rows = fetch(request, """
        SELECT term_sk, term, comment_count, video_count,
               CAST(comment_count AS double) / total_comment_count AS comment_share
    """ + base + " ORDER BY comment_count DESC, term ASC LIMIT ?", [*parameters, limit])
    return {
        "items": rows,
        "item_count": len(rows),
        "eligible_term_count": summary[0]["eligible_term_count"],
        "total_comment_count": summary[0]["total_comment_count"],
        "limit": limit,
        "min_comments": min_comments,
        "gold_build_id": COMMENT_TERMS_BUILD,
        "gold_snapshot_id": str(COMMENT_TERMS_SNAPSHOT),
        "counting_basis": "distinct_comment_sk_containing_term",
        "scope": "all_collected_comments_no_video_relevance_filter",
        "sentiment": False,
        "note": "Terms overlap across comments; do not sum shares to 100%.",
    }


def _release(relevance: Relevance):
    return {
        "gold_build_id": BUILD_ID,
        "fact_snapshot_id": FACT_SNAPSHOT,
        "keyword_snapshot_id": KEYWORD_SNAPSHOT,
        "release_video_count": 3089,
        "relevance_filter": relevance,
        "review_scope": "description_only_not_video_verified",
    }


@router.get("/keywords")
def get_keywords(request: Request, relevance: Relevance = "relevant"):
    rows = fetch(
        request,
        BASE
        + """
        SELECT k.keyword, count(*) AS video_count
        FROM keywords k JOIN videos v
          ON k.platform = v.platform AND k.source_video_id = v.source_video_id
        GROUP BY k.keyword ORDER BY k.keyword
    """,
        _video_parameters(relevance),
    )
    return {"items": rows, **_release(relevance)}


@router.get("/videos")
def get_videos(
    request: Request,
    keyword: str | None = Query(default=None, max_length=500),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0, le=10000),
    relevance: Relevance = "relevant",
):
    filters = (
        """
    WHERE EXISTS (
        SELECT 1 FROM keywords k
        WHERE k.platform = v.platform AND k.source_video_id = v.source_video_id
          AND k.keyword = ?
    )
    """
        if keyword
        else ""
    )
    parameters = _video_parameters(relevance)
    if keyword:
        parameters.append(keyword)
    summary = fetch(
        request,
        BASE
        + f"""
        SELECT count(*) AS total_videos,
               count(total_engagement) AS complete_engagement_videos,
               sum(total_engagement) AS complete_engagement_sum
        FROM videos v {filters}
    """,
        parameters,
    )[0]
    items = fetch(
        request,
        BASE
        + f"""
        SELECT v.platform, v.source_video_id, v.description, v.source_url,
               v.observed_at_raw, CAST(v.observed_at_utc AS VARCHAR) AS observed_at_utc,
               v.like_count, v.comment_count_reported, v.share_count,
               v.total_engagement,
               v.relevance_status, v.review_basis, v.review_note,
               v.source_video_verified
        FROM videos v {filters}
        ORDER BY v.total_engagement DESC NULLS LAST, v.source_video_id
        OFFSET ? ROWS FETCH FIRST ? ROWS ONLY
    """,
        [*parameters, offset, limit],
    )
    return {
        "items": items,
        "summary": summary,
        "limit": limit,
        "offset": offset,
        **_release(relevance),
    }


PROVINCE_BUILD_ID = (
    "sha256:9eb462ce1f92a2fdc53d9a21b85a971c6e7709d0e0a99871f855152f1cc7011a"
)
PROVINCE_SNAPSHOT = 5876913705798453303
PROVINCE_GEOGRAPHY_SNAPSHOT = 8170468655259078976


@router.get("/provinces")
def get_social_provinces(
    request: Request,
    geo_id: str | None = Query(default=None, min_length=1, max_length=150),
):
    sql = """
        SELECT
            f.social_province_sk,
            f.target_province_raw,
            f.geography_sk,
            f.geo_id,
            g.geo_name,
            f.geography_mapping_status,
            f.collected_video_count,
            f.relevant_video_count,
            f.uncertain_video_count,
            f.irrelevant_video_count,
            f.unreviewed_video_count,
            f.complete_relevant_video_count,
            f.relevant_engagement_sum,
            f.province_role,
            f.review_scope
        FROM travel.gold_v2.fact_social_province
        FOR VERSION AS OF ? f
        LEFT JOIN travel.gold_v2.dim_geography
        FOR VERSION AS OF ? g
            ON f.geography_sk = g.geography_sk
           AND f.geo_id = g.geo_id
           AND g.is_current = true
        WHERE f.gold_build_id = ?
    """

    parameters = [
        PROVINCE_SNAPSHOT,
        PROVINCE_GEOGRAPHY_SNAPSHOT,
        PROVINCE_BUILD_ID,
    ]

    if geo_id is not None:
        sql += " AND f.geo_id = ?"
        parameters.append(geo_id)

    sql += """
        ORDER BY
            f.relevant_video_count DESC,
            f.target_province_raw
    """

    items = fetch(request, sql, parameters)

    return {
        "items": items,
        "province_count": len(items),
        "gold_build_id": PROVINCE_BUILD_ID,
        "fact_snapshot_id": PROVINCE_SNAPSHOT,
        "geography_snapshot_id": PROVINCE_GEOGRAPHY_SNAPSHOT,
        "scope": "search_target_province",
        "review_scope": "description_only_not_video_verified",
        "counts_additive_across_provinces": False,
    }
