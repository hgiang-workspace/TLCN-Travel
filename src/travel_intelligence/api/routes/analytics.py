"""Reusable business-grain results; source Facts remain separate in Gold."""

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.database import GoldReadinessError

router = APIRouter(prefix="/api/v1/analytics", tags=["business analytics"])
Group = Annotated[str, Query(pattern=r"^[0-9a-f]{64}$")]
Point = Annotated[str, Query(pattern=r"^sha256:[0-9a-f]{64}$")]
Geo = Annotated[str, Query(min_length=1, max_length=150)]


def service(request):
    analytics = getattr(request.app.state, "business_analytics", None)
    if analytics is None:
        raise HTTPException(503, "Business analytics release is unavailable")
    return analytics


def execute(callback):
    try:
        return callback()
    except GoldReadinessError as exc:
        raise HTTPException(
            503, "Business analytics data is unavailable or ambiguous"
        ) from exc


@router.get("/events")
def events(request: Request, geo_id: Geo | None = None):
    analytics = service(request)
    items = execute(lambda: analytics.events(geo_id))
    return {"items": items, "event_count": len(items), **analytics.metadata()}


@router.get("/search-monthly")
def search_monthly(
    request: Request,
    normalization_group: Group,
    source_point_sk: Point | None = None,
    year: Annotated[int | None, Query(ge=1900, le=2100)] = None,
    event_padding: Annotated[int | None, Query(ge=0, le=3)] = None,
):
    analytics = service(request)
    return execute(
        lambda: analytics.search_monthly(
            normalization_group, source_point_sk, year, event_padding
        )
    )


@router.get("/weather-events")
def weather_events(
    request: Request,
    source_point_sk: Point,
    geo_id: Geo,
    padding_months: Annotated[int, Query(ge=0, le=3)] = 3,
):
    analytics = service(request)
    return execute(
        lambda: analytics.weather_events(source_point_sk, geo_id, padding_months)
    )
