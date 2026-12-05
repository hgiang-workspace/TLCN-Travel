"""Google Trends API over a pinned Gold snapshot."""

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.weather_trends import (
    selected_metadata,
    selected_relation,
    serving_metadata,
    use_conformed,
)

router = APIRouter(prefix="/api/v1/trends", tags=["trends"])

BUILD_ID = "sha256:760bcaeef72cd9a367eb2b719a5450b205e9f1a4e02ce1b500d0a9f83e7f7891"
SNAPSHOT_ID = 4461025884170917912


def fetch(request, sql, parameters):
    try:
        return request.app.state.database.fetch_all(sql, parameters)
    except GoldReadinessError as exc:
        raise HTTPException(
            status_code=503,
            detail="Google Trends Gold is unavailable",
        ) from exc


def metadata(request: Request):
    return {
        "source": "google_trends",
        "gold_build_id": BUILD_ID,
        "gold_snapshot_id": str(SNAPSHOT_ID),
        "metric": "relative_search_interest_0_100",
        "cross_keyword_comparison_allowed": False,
        "open_periods_excluded": True,
        **(selected_metadata(request, "trends") if use_conformed(request) else {}),
        **serving_metadata(request),
    }


def source(request: Request) -> tuple[str, list]:
    if use_conformed(request):
        return selected_relation(request, "trends")
    return (
        "(SELECT * FROM travel.gold_v2.fact_search_interest_monthly "
        "FOR VERSION AS OF ? WHERE gold_build_id = ?) source_rows",
        [SNAPSHOT_ID, BUILD_ID],
    )


@router.get("/series")
def series(request: Request):
    relation, parameters = source(request)
    sql = f"""
        SELECT normalization_group, geo_id, geo_name, keyword,
               search_geo, request_start, request_end,
               min(period_start) AS first_month,
               max(period_start) AS last_month,
               count(*) AS point_count
        FROM {relation}
        GROUP BY normalization_group, geo_id, geo_name, keyword,
                 search_geo, request_start, request_end
        ORDER BY geo_name, keyword, normalization_group
    """
    items = fetch(request, sql, parameters)
    return {
        "items": items,
        "series_count": len(items),
        **metadata(request),
    }


@router.get("/monthly")
def monthly(
    request: Request,
    normalization_group: Annotated[str, Query(pattern=r"^[0-9a-f]{64}$")],
):
    relation, parameters = source(request)
    sql = f"""
        SELECT period_start, interest_score, geo_id, geo_name,
               keyword, search_geo, normalization_group,
               request_start, request_end, source_is_partial
        FROM {relation}
        WHERE normalization_group = ?
        ORDER BY period_start
    """
    items = fetch(
        request,
        sql,
        [*parameters, normalization_group],
    )
    return {
        "items": items,
        "point_count": len(items),
        **metadata(request),
    }
