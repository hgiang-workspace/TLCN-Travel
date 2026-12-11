"""Pinned TripAdvisor place and dashboard endpoints backed by Gold v2."""

from __future__ import annotations

import logging
from typing import Annotated, Any, Literal

from fastapi import APIRouter, HTTPException, Query, Request, status

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.schemas import (
    AspectAnalyticsItem,
    CompareItem,
    GeographyItem,
    GeographyListResponse,
    PlaceAspect,
    PlaceListResponse,
    PlaceOverview,
    TripAdvisorOverviewResponse,
)

LOGGER = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1", tags=["tripadvisor"])

SortBy = Literal[
    "name",
    "source_rating",
    "eligible_review_count",
    "positive_review_share",
    "negative_review_share",
]
SortDirection = Literal["asc", "desc"]
_SORT_COLUMNS = {
    "name": "d.place_name",
    "source_rating": "o.source_rating",
    "eligible_review_count": "o.eligible_review_count",
    "positive_review_share": "o.positive_review_share",
    "negative_review_share": "o.negative_review_share",
}
_PLACE_COLUMNS = """
    d.place_id, d.place_name, d.place_type_raw, d.address_raw, d.geo_id,
    d.geo_name, d.geo_kind, o.source_rating, o.source_rating_scale,
    o.source_review_count, o.eligible_review_count, o.positive_review_count,
    o.neutral_review_count, o.negative_review_count, o.positive_review_share,
    o.neutral_review_share, o.negative_review_share
"""


def _settings(request: Request):
    return request.app.state.settings


def _base_cte(request: Request) -> tuple[str, list[Any]]:
    settings = _settings(request)
    return (
        """
        WITH d AS (
          SELECT p.*, g.geo_name, g.geo_kind
          FROM travel.gold_v2.dim_place FOR VERSION AS OF ? p
          LEFT JOIN travel.gold_v2.dim_geography FOR VERSION AS OF ? g
            ON p.geo_id = g.geo_id AND g.is_current
        ), o AS (
          SELECT * FROM travel.gold_v2.fact_place_overview FOR VERSION AS OF ?
          WHERE gold_build_id = ?
        )
        """,
        [
            settings.tripadvisor_dim_place_snapshot,
            settings.tripadvisor_dim_geography_snapshot,
            settings.tripadvisor_overview_snapshot,
            settings.tripadvisor_gold_build_id,
        ],
    )


def _filters(
    *,
    q: str | None,
    place_type: str | None,
    geo_ids: list[str],
) -> tuple[str, list[Any]]:
    clauses = []
    values: list[Any] = []
    if q:
        clauses.append("lower(d.place_name) LIKE lower(?)")
        values.append(f"%{q}%")
    for column, value in (("d.place_type_raw", place_type),):
        if value is not None:
            clauses.append(f"{column} = ?")
            values.append(value)
    if geo_ids:
        clauses.append(f"d.geo_id IN ({', '.join('?' for _ in geo_ids)})")
        values.extend(geo_ids)
    return (" AND ".join(clauses) if clauses else "TRUE"), values


def _fetch(request: Request, sql: str, parameters: list[Any] | tuple[Any, ...]):
    try:
        return request.app.state.database.fetch_all(sql, tuple(parameters))
    except GoldReadinessError as exc:
        LOGGER.exception("TripAdvisor Gold query failed", exc_info=exc)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="TripAdvisor Gold data is unavailable",
        ) from exc


def _place(row: dict[str, Any]) -> PlaceOverview:
    numeric = {
        "source_rating",
        "source_rating_scale",
        "positive_review_share",
        "neutral_review_share",
        "negative_review_share",
    }
    integers = {
        "source_review_count",
        "eligible_review_count",
        "positive_review_count",
        "neutral_review_count",
        "negative_review_count",
    }
    values = dict(row)
    for key in numeric:
        if values.get(key) is not None:
            values[key] = float(values[key])
    for key in integers:
        if values.get(key) is not None:
            values[key] = int(values[key])
    return PlaceOverview(**values)


def _aspect(row: dict[str, Any]) -> PlaceAspect:
    values = dict(row)
    for key in (
        "aspect_review_count",
        "positive_review_count",
        "neutral_review_count",
        "negative_review_count",
        "total_mention_count",
    ):
        values[key] = int(values[key])
    for key in ("positive_review_share", "negative_review_share"):
        if values.get(key) is not None:
            values[key] = float(values[key])
    return PlaceAspect(**values)


@router.get("/places", response_model=PlaceListResponse)
def list_places(
    request: Request,
    q: Annotated[str | None, Query(max_length=160)] = None,
    place_type: Annotated[str | None, Query(max_length=100)] = None,
    geo_id: Annotated[list[str], Query(max_length=160)] = [],
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
    sort_by: SortBy = "eligible_review_count",
    direction: SortDirection = "desc",
) -> PlaceListResponse:
    cte, parameters = _base_cte(request)
    where, filter_values = _filters(
        q=q,
        place_type=place_type,
        geo_ids=geo_id,
    )
    count_rows = _fetch(
        request,
        f"{cte} SELECT count(*) AS total FROM d JOIN o ON d.place_id = o.place_id "
        f"WHERE {where}",
        [*parameters, *filter_values],
    )
    total = int(count_rows[0]["total"]) if count_rows else 0
    order = f"{_SORT_COLUMNS[sort_by]} {direction.upper()} NULLS LAST, d.place_id ASC"
    rows = _fetch(
        request,
        f"{cte} SELECT {_PLACE_COLUMNS} FROM d JOIN o ON d.place_id = o.place_id "
        f"WHERE {where} ORDER BY {order} OFFSET {offset} ROWS "
        f"FETCH NEXT {limit} ROWS ONLY",
        [*parameters, *filter_values],
    )
    return PlaceListResponse(
        items=[_place(row) for row in rows], total=total, limit=limit, offset=offset
    )


@router.get("/geographies", response_model=GeographyListResponse)
def list_geographies(
    request: Request,
    q: Annotated[str | None, Query(max_length=120)] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 64,
) -> GeographyListResponse:
    settings = _settings(request)
    where = "TRUE" if not q else "lower(g.geo_name) LIKE lower(?)"
    values: list[Any] = [
        settings.tripadvisor_dim_geography_snapshot,
        settings.tripadvisor_dim_place_snapshot,
    ]
    if q:
        values.append(f"%{q}%")
    values.append(limit)
    rows = _fetch(
        request,
        f"""SELECT g.geo_id, g.geo_name, g.geo_kind,
                   count(p.place_id) AS place_count
            FROM travel.gold_v2.dim_geography FOR VERSION AS OF ? g
            LEFT JOIN travel.gold_v2.dim_place FOR VERSION AS OF ? p
              ON p.geo_id = g.geo_id
            WHERE g.is_current AND {where}
            GROUP BY g.geo_id, g.geo_name, g.geo_kind
            ORDER BY place_count DESC, g.geo_name ASC
            LIMIT ?""",
        values,
    )
    return GeographyListResponse(
        items=[
            GeographyItem(**{**row, "place_count": int(row["place_count"])})
            for row in rows
        ]
    )


@router.get("/places/{place_id}", response_model=PlaceOverview)
def get_place(request: Request, place_id: str) -> PlaceOverview:
    cte, parameters = _base_cte(request)
    rows = _fetch(
        request,
        f"{cte} SELECT {_PLACE_COLUMNS} FROM d JOIN o ON d.place_id = o.place_id "
        "WHERE d.place_id = ?",
        [*parameters, place_id],
    )
    if not rows:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Place not found"
        )
    return _place(rows[0])


@router.get("/places/{place_id}/aspects", response_model=list[PlaceAspect])
def get_place_aspects(request: Request, place_id: str) -> list[PlaceAspect]:
    get_place(request, place_id)
    settings = _settings(request)
    rows = _fetch(
        request,
        """
        SELECT aspect_code, aspect_review_count, positive_review_count,
               neutral_review_count, negative_review_count, total_mention_count,
               positive_review_share, negative_review_share
        FROM travel.gold_v2.fact_place_aspect FOR VERSION AS OF ?
        WHERE gold_build_id = ? AND place_id = ?
        ORDER BY aspect_review_count DESC, aspect_code ASC
        """,
        [
            settings.tripadvisor_aspect_snapshot,
            settings.tripadvisor_gold_build_id,
            place_id,
        ],
    )
    return [_aspect(row) for row in rows]


@router.get("/analytics/overview", response_model=TripAdvisorOverviewResponse)
def analytics_overview(
    request: Request,
    place_type: Annotated[str | None, Query(max_length=100)] = None,
    geo_id: Annotated[list[str], Query(max_length=160)] = [],
) -> TripAdvisorOverviewResponse:
    cte, parameters = _base_cte(request)
    where, values = _filters(
        q=None,
        place_type=place_type,
        geo_ids=geo_id,
    )
    rows = _fetch(
        request,
        f"""{cte}
        SELECT count(*) total_places,
               count_if(o.eligible_review_count > 0) places_with_eligible_reviews,
               coalesce(sum(o.eligible_review_count), 0)
                 total_eligible_review_occurrences,
               coalesce(sum(o.positive_review_count), 0) positive_review_count,
               coalesce(sum(o.neutral_review_count), 0) neutral_review_count,
               coalesce(sum(o.negative_review_count), 0) negative_review_count,
               count_if(o.source_rating IS NOT NULL) places_with_source_rating,
               avg(o.source_rating) average_source_rating
        FROM d JOIN o ON d.place_id = o.place_id WHERE {where}
        """,
        [*parameters, *values],
    )
    row = rows[0]
    denominator = int(row["total_eligible_review_occurrences"])
    return TripAdvisorOverviewResponse(
        total_places=int(row["total_places"]),
        places_with_eligible_reviews=int(row["places_with_eligible_reviews"]),
        total_eligible_review_occurrences=denominator,
        positive_review_count=int(row["positive_review_count"]),
        neutral_review_count=int(row["neutral_review_count"]),
        negative_review_count=int(row["negative_review_count"]),
        positive_review_share=(
            float(row["positive_review_count"]) / denominator if denominator else None
        ),
        neutral_review_share=(
            float(row["neutral_review_count"]) / denominator if denominator else None
        ),
        negative_review_share=(
            float(row["negative_review_count"]) / denominator if denominator else None
        ),
        places_with_source_rating=int(row["places_with_source_rating"]),
        average_source_rating=(
            float(row["average_source_rating"])
            if row["average_source_rating"] is not None
            else None
        ),
    )


@router.get("/analytics/aspects", response_model=list[AspectAnalyticsItem])
def analytics_aspects(
    request: Request,
    place_type: Annotated[str | None, Query(max_length=100)] = None,
    geo_id: Annotated[list[str], Query(max_length=160)] = [],
) -> list[AspectAnalyticsItem]:
    settings = _settings(request)
    filters, values = _filters(
        q=None,
        place_type=place_type,
        geo_ids=geo_id,
    )
    charts = getattr(request.app.state, "five_fact_charts", None)
    rows = (
        []
        if charts
        else _fetch(
            request,
            f"""
        WITH d AS (
          SELECT * FROM travel.gold_v2.dim_place FOR VERSION AS OF ?
        ), a AS (
          SELECT * FROM travel.gold_v2.fact_place_aspect FOR VERSION AS OF ?
          WHERE gold_build_id = ?
        )
        SELECT a.aspect_code, sum(a.aspect_review_count) aspect_review_count,
               sum(a.positive_review_count) positive_review_count,
               sum(a.neutral_review_count) neutral_review_count,
               sum(a.negative_review_count) negative_review_count,
               sum(a.total_mention_count) total_mention_count
        FROM d JOIN a ON d.place_id = a.place_id WHERE {filters}
        GROUP BY a.aspect_code ORDER BY aspect_review_count DESC, a.aspect_code ASC
        """,
            [
                settings.tripadvisor_dim_place_snapshot,
                settings.tripadvisor_aspect_snapshot,
                settings.tripadvisor_gold_build_id,
                *values,
            ],
        )
    )
    if charts:
        try:
            rows = charts.aspects(filters, values)
        except GoldReadinessError as exc:
            raise HTTPException(503, "Five-Fact aspect data is unavailable") from exc
    output = []
    for row in rows:
        denominator = int(row["aspect_review_count"])
        output.append(
            AspectAnalyticsItem(
                **_aspect(
                    {
                        **row,
                        "positive_review_share": (
                            float(row["positive_review_count"]) / denominator
                            if denominator
                            else None
                        ),
                        "negative_review_share": (
                            float(row["negative_review_count"]) / denominator
                            if denominator
                            else None
                        ),
                    }
                ).model_dump()
            )
        )
    return output


@router.get("/analytics/compare", response_model=list[CompareItem])
def compare_places(
    request: Request,
    place_id: Annotated[list[str], Query(min_length=1, max_length=20)],
) -> list[CompareItem]:
    if len(set(place_id)) != len(place_id):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="place_id values must be unique",
        )
    placeholders = ", ".join("?" for _ in place_id)
    cte, parameters = _base_cte(request)
    overview_rows = _fetch(
        request,
        f"{cte} SELECT {_PLACE_COLUMNS} FROM d JOIN o ON d.place_id = o.place_id "
        f"WHERE d.place_id IN ({placeholders})",
        [*parameters, *place_id],
    )
    settings = _settings(request)
    aspect_rows = _fetch(
        request,
        f"""SELECT place_id, aspect_code, aspect_review_count, positive_review_count,
                   neutral_review_count, negative_review_count, total_mention_count,
                   positive_review_share, negative_review_share
            FROM travel.gold_v2.fact_place_aspect FOR VERSION AS OF ?
            WHERE gold_build_id = ? AND place_id IN ({placeholders})
            ORDER BY aspect_review_count DESC, aspect_code ASC""",
        [
            settings.tripadvisor_aspect_snapshot,
            settings.tripadvisor_gold_build_id,
            *place_id,
        ],
    )
    overviews = {row["place_id"]: _place(row) for row in overview_rows}
    aspects: dict[str, list[PlaceAspect]] = {}
    for row in aspect_rows:
        aspects.setdefault(str(row["place_id"]), []).append(_aspect(row))
    return [
        CompareItem(
            place_id=selected,
            known=selected in overviews,
            overview=overviews.get(selected),
            aspects=aspects.get(selected, []),
        )
        for selected in place_id
    ]


__all__ = ["router"]
