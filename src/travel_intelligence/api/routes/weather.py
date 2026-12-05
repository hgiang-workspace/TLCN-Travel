"""Weather chart endpoints with a reversible, jointly selected Gold source."""

from datetime import date
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.weather_trends import (
    selected_metadata,
    selected_relation,
    serving_metadata,
    use_conformed,
    weather_month_key,
)

router = APIRouter(prefix="/api/v1/weather", tags=["weather"])
BUILD_ID = "sha256:2a42fafff98e2895746d39806986b7b2cfe1f85d79cd1e9b462f0c38c5c2633f"
SNAPSHOT_ID = 1696983231608823556


def metadata(request: Request) -> dict:
    return {
        "source": "open_meteo",
        "gold_build_id": BUILD_ID,
        "gold_snapshot_id": str(SNAPSHOT_ID),
        "temperature_unit": "°C",
        "rain_unit": "mm",
        "temperature_measure": "mean_daily_mean_temperature",
        "rain_measure": "sum_daily_rain_not_all_precipitation",
        "coordinate_basis": "requested_source_point",
        "geography_scope": "raw_source_label_not_province_area_average",
        "incomplete_months_excluded": True,
        "model_requested": "era5",
        "model_verification_basis": "explicit_request_not_independent_model_audit",
        **(selected_metadata(request, "weather") if use_conformed(request) else {}),
        **serving_metadata(request),
    }


def source(request: Request) -> tuple[str, list]:
    if use_conformed(request):
        return selected_relation(request, "weather")
    return (
        "(SELECT * FROM travel.gold_v2.fact_weather_monthly "
        "FOR VERSION AS OF ? WHERE gold_build_id = ?) source_rows",
        [SNAPSHOT_ID, BUILD_ID],
    )


def fetch(request: Request, sql: str, parameters: list) -> list[dict]:
    try:
        return request.app.state.database.fetch_all(sql, parameters)
    except GoldReadinessError as exc:
        raise HTTPException(
            status_code=503,
            detail="Weather Gold is temporarily unavailable",
        ) from exc


@router.get("/points")
def points(request: Request):
    relation, parameters = source(request)
    items = fetch(
        request,
        f"""
        SELECT source_point_sk, location_label_raw, latitude, longitude,
               min(period_start) AS first_month,
               max(period_start) AS last_month, count(*) AS month_count,
               array_agg(DISTINCT year(period_start)) AS years
        FROM {relation}
        GROUP BY source_point_sk, location_label_raw, latitude, longitude
        ORDER BY location_label_raw, source_point_sk
    """,
        parameters,
    )
    if not items:
        raise HTTPException(
            status_code=503,
            detail="Pinned weather Gold build is empty",
        )
    items = [dict(row, years=sorted(row["years"])) for row in items]
    return {"items": items, "source_point_count": len(items), **metadata(request)}


@router.get("/monthly")
def monthly(
    request: Request,
    source_point_sk: Annotated[str, Query(pattern=r"^sha256:[0-9a-f]{64}$")],
    year: Annotated[int | None, Query(ge=1900, le=2100)] = None,
):
    relation, parameters = source(request)
    sql = f"""
        SELECT weather_month_sk, source_point_sk, location_label_raw,
               period_start, temperature_mean_c, rain_sum_mm,
               expected_days, available_days, valid_temperature_days,
               valid_rain_days, month_complete, temperature_unit, rain_unit,
               source_timezone, latitude, longitude
        FROM {relation}
        WHERE source_point_sk = ?
    """
    parameters.append(source_point_sk)
    if year is not None:
        sql += " AND period_start >= CAST(? AS DATE) AND period_start < CAST(? AS DATE)"
        parameters.extend(
            [
                date(year, 1, 1).isoformat(),
                date(year + 1, 1, 1).isoformat(),
            ]
        )
    sql += " ORDER BY period_start"
    items = fetch(request, sql, parameters)
    if use_conformed(request):
        items = [
            dict(
                row,
                weather_month_sk=weather_month_key(
                    source_point_sk, row["period_start"]
                ),
            )
            for row in items
        ]
    return {
        "items": items,
        "point_count": len(items),
        "source_point_sk": source_point_sk,
        "year_filter": year,
        **metadata(request),
    }
