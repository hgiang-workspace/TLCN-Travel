"""Read-only TikTok dashboard over existing, pinned Gold releases."""

import json
import math
from collections import defaultdict
from statistics import median

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.gold.comment_explorer import normalize

router = APIRouter(prefix="/dashboard", tags=["social"])
COUNTERS = ("like_count", "comment_count_reported", "share_count")
# Display exclusions only; keep negated phrases and the published counts intact.
FILLERS = set(
    """
và là thì mà của với nhưng cho để ở tại trong này đó mình tôi bạn em anh chị
ơi ạ á nha nhé nè đi có quá xin nào vậy rồi luôn được đâu cũng đây về lên đã
lắm vào mới còn đến gì không chưa chẳng chả đừng ko k kk kkk haha hahaha hihi
hehe huhu hi ha hihi ib inbox fl follow fyp xuhuong xu_hướng tym tim cmt rep
ad admin tiktok viral tag share like comment dc nek nhe ak ah uk uh um dạ vâng
""".split()
) | {"xu hướng", "đề xuất"}


def _known(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


def _counter_totals(rows: list[dict]) -> dict:
    totals = {}
    for field in COUNTERS:
        values = [r[field] for r in rows if _known(r.get(field))]
        totals[field] = sum(values) if values else None
        totals[field + "_known_videos"] = len(values)
    return totals


def aggregate_videos(
    rows: list[dict], province: str, keyword: str, offset: int, limit: int
) -> dict:
    """Use the full cohort, deduplicating source identity before every metric."""
    videos = {}
    memberships = defaultdict(set)
    provinces = set()
    for row in rows:
        identity = row["source_video_id"]
        videos.setdefault(
            identity,
            {
                k: v
                for k, v in row.items()
                if k not in {"keyword", "target_province_raw"}
            },
        )
        target = row.get("target_province_raw")
        if target:
            provinces.add(target)
        if (not province or target == province) and row.get("keyword"):
            memberships[row["keyword"]].add(identity)
    cohort = set(videos) if not province else set().union(*memberships.values())
    selected = cohort if not keyword else memberships.get(keyword, set())
    selected_rows = [videos[key] for key in selected]
    totals = _counter_totals(selected_rows)
    groups = []
    for name, ids in sorted(memberships.items()):
        complete = [
            videos[key]
            for key in ids
            if all(_known(videos[key].get(field)) for field in COUNTERS)
        ]
        if len(complete) >= 3:
            # The eligibility threshold ensures every counter has known values.
            counts = _counter_totals([videos[key] for key in ids])
            groups.append(
                {
                    "keyword": name,
                    **counts,
                    "total_interactions": sum(counts[field] for field in COUNTERS),
                    "valid_video_count": len(complete),
                    "total_video_count": len(ids),
                    "median_likes": median(r["like_count"] for r in complete),
                    "median_shares": median(r["share_count"] for r in complete),
                    "median_comments": median(
                        r["comment_count_reported"] for r in complete
                    ),
                }
            )
    selected_rows.sort(
        key=lambda r: (
            -(r.get("like_count") if _known(r.get("like_count")) else -1),
            r["source_video_id"],
        )
    )
    return {
        "summary": {"video_count": len(selected), **totals},
        "groups": groups,
        "provinces": sorted(provinces),
        "keywords": sorted(memberships),
        "details": selected_rows[offset : offset + limit],
        "detail_total": len(selected_rows),
        "offset": offset,
        "limit": limit,
        "province": province,
        "keyword": keyword,
    }


@router.get("")
def dashboard(
    request: Request,
    province: str = Query(default="", max_length=150),
    keyword: str = Query(default="", max_length=500),
    offset: int = Query(default=0, ge=0, le=10000),
    limit: int = Query(default=20, ge=1, le=100),
):
    from travel_intelligence.api.routes.social import (
        BUILD_ID,
        FACT_SNAPSHOT,
        KEYWORD_SNAPSHOT,
    )

    # No page limit before aggregation. Select the whole latest observation;
    # never combine counters from different observations of the same video.
    sql = """
        WITH ranked AS (
            SELECT *, row_number() OVER (
                PARTITION BY platform, source_video_id
                ORDER BY observed_at_utc DESC NULLS LAST, observation_id DESC
            ) AS rn
            FROM travel.gold_v2.fact_social_video_reviewed
            FOR VERSION AS OF ? WHERE gold_build_id = ? AND platform = 'tiktok'
        ), membership AS (
            SELECT DISTINCT platform, source_video_id, keyword, target_province_raw
            FROM travel.gold_v2.bridge_social_video_keyword_reviewed
            FOR VERSION AS OF ? WHERE gold_build_id = ?
        )
        SELECT v.source_video_id, v.description, v.source_url,
               v.like_count, v.comment_count_reported, v.share_count,
               k.keyword, k.target_province_raw
        FROM ranked v LEFT JOIN membership k
            ON v.platform = k.platform AND v.source_video_id = k.source_video_id
        WHERE v.rn = 1
        ORDER BY v.source_video_id, k.target_province_raw, k.keyword
    """
    try:
        rows = request.app.state.database.fetch_all(
            sql, [FACT_SNAPSHOT, BUILD_ID, KEYWORD_SNAPSHOT, BUILD_ID]
        )
        return aggregate_videos(rows, province, keyword, offset, limit)
    except GoldReadinessError as exc:
        raise HTTPException(503, "Chưa tải được dữ liệu TikTok") from exc


def rank_terms(
    rows: list[dict],
    denominator: int | None,
    minimum: int,
    min_videos: int,
    topic: str,
    limit: int,
) -> list[dict]:
    items = []
    for row in rows:
        text = normalize(row["term"])
        if (
            text in FILLERS
            or len(text) < 2
            or row["comment_count"] < minimum
            or row["video_count"] < min_videos
            or (topic != "all" and topic not in row["topic_codes"])
        ):
            continue
        item = dict(row)
        item["evidence_sample"] = json.loads(item.pop("evidence_json", "[]"))
        item["comment_share"] = (
            row["comment_count"] / denominator if denominator else None
        )
        items.append(item)
    # Prefer meaningful phrases and breadth when choosing the visible vocabulary.
    # Font size always uses the unmodified number of mentioning comments.
    items.sort(
        key=lambda r: (
            -(
                r["comment_count"]
                * (1.2 if " " in r["term"] else 1)
                * (1 + min(r["video_count"], 10) / 20)
            ),
            -r["video_count"],
            r["term"],
        )
    )
    return items[:limit]


@router.get("/terms")
def terms(
    request: Request,
    province: str = Query(default="", max_length=150),
    keyword: str = Query(default="", max_length=500),
    minimum: int = Query(default=1, ge=1, le=13241),
    min_videos: int = Query(default=1, ge=1, le=3089),
    topic: str = Query(
        default="all",
        pattern="^(all|cost|transport|food|stay|experience|unclassified)$",
    ),
    limit: int = Query(default=25, ge=1, le=50),
):
    from travel_intelligence.api.routes.social import (
        COMMENT_TERMS_BUILD,
        COMMENT_TERMS_SNAPSHOT,
    )

    service = getattr(request.app.state, "comment_explorer", None)
    if service is None:
        raise HTTPException(503, "Chưa tải được bình luận")
    base, params = service.base()
    scope = "keyword" if keyword else "province"
    filters = " AND scope_type = ?"
    params = [*params, scope]
    if province:
        filters += " AND target_province_raw = ?"
        params.append(province)
    if keyword:
        filters += " AND keyword_raw = ?"
        params.append(keyword)
    db = request.app.state.database
    try:
        if not province and not keyword:
            # National denominator is not the sum of overlapping provinces.
            source = db.fetch_all(
                """
                SELECT max(total_comment_count) AS n,
                       arbitrary(silver_build_id) AS silver_build_id,
                       arbitrary(silver_snapshot_id) AS comment_snapshot_id
                FROM travel.gold_v2.fact_tiktok_comment_term
                FOR VERSION AS OF ? WHERE gold_build_id = ?
            """,
                [COMMENT_TERMS_SNAPSHOT, COMMENT_TERMS_BUILD],
            )[0]
            lineage = db.fetch_all(
                "SELECT DISTINCT silver_build_id, comment_snapshot_id" + base,
                service.base()[1],
            )
            expected = {
                "silver_build_id": source["silver_build_id"],
                "comment_snapshot_id": str(source["comment_snapshot_id"]),
            }
            if lineage != [expected]:
                raise GoldReadinessError("Comment sources do not match")
            denominator = source["n"]
        else:
            totals = db.fetch_all(
                "SELECT group_id, max(total_comment_count) AS n"
                + base
                + filters
                + " GROUP BY group_id",
                params,
            )
            # Current mapping has exactly one group per keyword. If that changes,
            # withhold the ratio instead of adding overlapping denominators.
            denominator = totals[0]["n"] if len(totals) == 1 else None
        rows = db.fetch_all(
            """
            WITH candidates AS (
                SELECT *, row_number() OVER (
                    PARTITION BY term, video_sk ORDER BY group_id
                ) AS rn
        """
            + base
            + filters
            + """
                AND cloud_eligible = true
            )
            SELECT term, arbitrary(topic_codes) AS topic_codes,
                   sum(comment_count) AS comment_count, count(*) AS video_count,
                   json_format(CAST(transform(
                       slice(flatten(array_agg(evidence_sample ORDER BY video_sk)),1,6),
                       e -> map(ARRAY['comment_sk','comment_text','content_url'],
                                ARRAY[e.comment_sk,e.comment_text,e.content_url])
                   ) AS JSON)) AS evidence_json
            FROM candidates WHERE rn = 1 GROUP BY term
        """,
            params,
        )
        return {
            "items": rank_terms(rows, denominator, minimum, min_videos, topic, limit),
            "total_comment_count": denominator,
            "province": province,
            "keyword": keyword,
        }
    except GoldReadinessError as exc:
        raise HTTPException(503, "Chưa tải được bình luận") from exc
