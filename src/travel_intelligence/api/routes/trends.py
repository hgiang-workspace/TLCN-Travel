"""Google Trends API over a pinned Gold snapshot."""

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.config import dashboard_gold_pin, rewrite_dashboard_sql
from travel_intelligence.api.database import GoldReadinessError

router = APIRouter(prefix="/api/v1/trends", tags=["trends"])

def fetch(request, sql, parameters):
    try:
        return request.app.state.database.fetch_all(rewrite_dashboard_sql(request, "trends", sql), parameters)
    except GoldReadinessError as exc:
        raise HTTPException(
            status_code=503,
            detail="Google Trends Gold is unavailable",
        ) from exc


def metadata(snapshot, build):
    return {
        "source": "google_trends",
        "gold_build_id": build,
        "gold_snapshot_id": str(snapshot),
        "metric": "relative_search_interest_0_100",
        "cross_keyword_comparison_allowed": False,
        "open_periods_excluded": True,
    }


@router.get("/series")
def series(request: Request):
    snapshot, build = dashboard_gold_pin("TRENDS", request)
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
    items = fetch(request, sql, [snapshot, build])
    return {
        "items": items,
        "series_count": len(items),
        **metadata(snapshot, build),
    }


@router.get("/monthly")
def monthly(
    request: Request,
    normalization_group: Annotated[
        str, Query(pattern=r"^[0-9a-f]{64}$")
    ],
):
    snapshot, build = dashboard_gold_pin("TRENDS", request)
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
        [snapshot, build, normalization_group],
    )
    return {
        "items": items,
        "point_count": len(items),
        **metadata(snapshot, build),
    }
