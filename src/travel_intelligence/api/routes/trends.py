"""Google Trends API over a pinned Gold snapshot."""

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.database import GoldReadinessError

router = APIRouter(prefix="/api/v1/trends", tags=["trends"])

BUILD_ID = (
    "sha256:760bcaeef72cd9a367eb2b719a5450b205e9f1a4e02ce1b500d0a9f83e7f7891"
)
SNAPSHOT_ID = 4461025884170917912


def fetch(request, sql, parameters):
    try:
        return request.app.state.database.fetch_all(sql, parameters)
    except GoldReadinessError as exc:
        raise HTTPException(
            status_code=503,
            detail="Google Trends Gold is unavailable",
        ) from exc


def metadata():
    return {
        "source": "google_trends",
        "gold_build_id": BUILD_ID,
        "gold_snapshot_id": str(SNAPSHOT_ID),
        "metric": "relative_search_interest_0_100",
        "cross_keyword_comparison_allowed": False,
        "open_periods_excluded": True,
    }


@router.get("/series")
def series(request: Request):
    sql = """
        SELECT normalization_group, geo_id, geo_name, keyword,
               search_geo, request_start, request_end,
               min(period_start) AS first_month,
               max(period_start) AS last_month,
               count(*) AS point_count
        FROM travel.gold_v2.fact_search_interest_monthly
        FOR VERSION AS OF ?
        WHERE gold_build_id = ?
        GROUP BY normalization_group, geo_id, geo_name, keyword,
                 search_geo, request_start, request_end
        ORDER BY geo_name, keyword, normalization_group
    """
    items = fetch(request, sql, [SNAPSHOT_ID, BUILD_ID])
    return {
        "items": items,
        "series_count": len(items),
        **metadata(),
    }


@router.get("/monthly")
def monthly(
    request: Request,
    normalization_group: Annotated[
        str, Query(pattern=r"^[0-9a-f]{64}$")
    ],
):
    sql = """
        SELECT period_start, interest_score, geo_id, geo_name,
               keyword, search_geo, normalization_group,
               request_start, request_end, source_is_partial
        FROM travel.gold_v2.fact_search_interest_monthly
        FOR VERSION AS OF ?
        WHERE gold_build_id = ?
          AND normalization_group = ?
        ORDER BY period_start
    """
    items = fetch(
        request,
        sql,
        [SNAPSHOT_ID, BUILD_ID, normalization_group],
    )
    return {
        "items": items,
        "point_count": len(items),
        **metadata(),
    }