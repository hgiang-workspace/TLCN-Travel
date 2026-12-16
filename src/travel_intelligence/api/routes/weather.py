"""Read-only weather chart endpoints over the owner-verified monthly Gold snapshot."""

from datetime import date
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.config import current_release, dashboard_gold_pin, rewrite_dashboard_sql
from travel_intelligence.api.database import GoldReadinessError

router = APIRouter(prefix="/api/v1/weather", tags=["weather"])
def metadata(snapshot, build) -> dict:
    return {
        "source": "open_meteo", "gold_build_id": build,
        "gold_snapshot_id": str(snapshot),
        "temperature_unit": "°C", "rain_unit": "mm",
        "temperature_measure": "mean_daily_mean_temperature",
        "rain_measure": "sum_daily_rain_not_all_precipitation",
        "coordinate_basis": "requested_source_point",
        "geography_scope": "raw_source_label_not_province_area_average",
        "incomplete_months_excluded": True,
        "model_requested": "era5",
        "model_verification_basis": "explicit_request_not_independent_model_audit",
    }


def fetch(request: Request, sql: str, parameters: list) -> list[dict]:
    try:
        return request.app.state.database.fetch_all(rewrite_dashboard_sql(request, "weather", sql), parameters)
    except GoldReadinessError as exc:
        raise HTTPException(
            status_code=503, detail="Weather Gold is temporarily unavailable",
        ) from exc


@router.get("/points")
def points(request: Request):
    snapshot, build = dashboard_gold_pin("WEATHER", request)
    items = fetch(request, """
        SELECT source_point_sk, location_label_raw, latitude, longitude,
               min(period_start) AS first_month,
               max(period_start) AS last_month, count(*) AS month_count,
               array_agg(DISTINCT year(period_start)) AS years
        FROM travel.gold_v2.fact_weather_monthly
        FOR VERSION AS OF ?
        WHERE gold_build_id = ?
        GROUP BY source_point_sk, location_label_raw, latitude, longitude
        ORDER BY location_label_raw, source_point_sk
    """, [snapshot, build])
    if not items and current_release(request, "weather") is None:
        raise HTTPException(
            status_code=503, detail="Pinned weather Gold build is empty",
        )
    items = [dict(row, years=sorted(row["years"])) for row in items]
    return {"items": items, "source_point_count": len(items), **metadata(snapshot, build)}


@router.get("/monthly")
def monthly(
    request: Request,
    source_point_sk: Annotated[str, Query(pattern=r"^sha256:[0-9a-f]{64}$")],
    year: Annotated[int | None, Query(ge=1900, le=2100)] = None,
):
    snapshot, build = dashboard_gold_pin("WEATHER", request)
    sql = """
        SELECT weather_month_sk, source_point_sk, location_label_raw,
               period_start, temperature_mean_c, rain_sum_mm,
               expected_days, available_days, valid_temperature_days,
               valid_rain_days, month_complete, temperature_unit, rain_unit,
               source_timezone, latitude, longitude
        FROM travel.gold_v2.fact_weather_monthly
        FOR VERSION AS OF ?
        WHERE gold_build_id = ? AND source_point_sk = ?
    """
    parameters = [snapshot, build, source_point_sk]
    if year is not None:
        sql += " AND period_start >= CAST(? AS DATE) AND period_start < CAST(? AS DATE)"
        parameters.extend([
            date(year, 1, 1).isoformat(), date(year + 1, 1, 1).isoformat(),
        ])
    sql += " ORDER BY period_start"
    items = fetch(request, sql, parameters)
    return {
        "items": items, "point_count": len(items),
        "source_point_sk": source_point_sk, "year_filter": year,
        **metadata(snapshot, build),
    }
