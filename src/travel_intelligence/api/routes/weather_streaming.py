"""Read current forecasts and ingestion status from PostgreSQL."""

from __future__ import annotations

import logging
from datetime import date as LocalDate
from typing import Literal

import asyncpg
from fastapi import APIRouter, HTTPException, Request
from pydantic import AwareDatetime, BaseModel

router = APIRouter(prefix="/api/v1/weather", tags=["weather"])
LOGGER = logging.getLogger(__name__)
ACQUIRE_TIMEOUT_SECONDS = 5
QUERY_TIMEOUT_SECONDS = 5

CALENDAR_SQL = """
WITH calendar AS (
    SELECT (statement_timestamp() AT TIME ZONE 'Asia/Ho_Chi_Minh')::date AS today
)
"""

HOURLY_SQL = (
    CALENDAR_SQL
    + """
SELECT calendar.today, forecast.forecast_time, forecast.temperature_2m,
       forecast.precipitation AS rain, forecast.fetched_at, forecast.processed_at
FROM weather_streaming.cities AS city
CROSS JOIN calendar
LEFT JOIN weather_streaming.hourly_forecast AS forecast
    ON forecast.city_id = city.city_id
   AND forecast.forecast_time >=
       (calendar.today::timestamp AT TIME ZONE 'Asia/Ho_Chi_Minh')
   AND forecast.forecast_time <
       ((calendar.today + 1)::timestamp AT TIME ZONE 'Asia/Ho_Chi_Minh')
WHERE city.city_id = $1
ORDER BY forecast.forecast_time
"""
)

DAILY_SQL = (
    CALENDAR_SQL
    + """
SELECT calendar.today + 1 AS start_date, calendar.today + 7 AS end_date,
       forecast.forecast_date, forecast.temperature_2m_max, forecast.temperature_2m_min,
       forecast.precipitation_sum AS rain_sum, forecast.wind_speed_10m_max,
       forecast.fetched_at, forecast.processed_at
FROM weather_streaming.cities AS city
CROSS JOIN calendar
LEFT JOIN weather_streaming.daily_forecast AS forecast
    ON forecast.city_id = city.city_id
   AND forecast.forecast_date BETWEEN calendar.today + 1 AND calendar.today + 7
WHERE city.city_id = $1
ORDER BY forecast.forecast_date
"""
)


class City(BaseModel):
    city_id: str
    city_name: str | None
    latitude: float | None
    longitude: float | None
    timezone: str | None


class CitiesResponse(BaseModel):
    items: list[City]


class HourlyForecast(BaseModel):
    forecast_time: AwareDatetime
    temperature_2m: float | None
    rain: float | None
    fetched_at: AwareDatetime | None
    processed_at: AwareDatetime | None


class HourlyResponse(BaseModel):
    city_id: str
    timezone: Literal["Asia/Ho_Chi_Minh"] = "Asia/Ho_Chi_Minh"
    date: LocalDate
    expected_count: Literal[24] = 24
    items: list[HourlyForecast]


class DailyForecast(BaseModel):
    forecast_date: LocalDate
    temperature_2m_max: float | None
    temperature_2m_min: float | None
    rain_sum: float | None
    wind_speed_10m_max: float | None
    fetched_at: AwareDatetime | None
    processed_at: AwareDatetime | None


class DailyResponse(BaseModel):
    city_id: str
    timezone: Literal["Asia/Ho_Chi_Minh"] = "Asia/Ho_Chi_Minh"
    start_date: LocalDate
    end_date: LocalDate
    expected_count: Literal[7] = 7
    items: list[DailyForecast]


class IngestionStatus(BaseModel):
    city_id: str
    status: str | None
    last_checked_at: AwareDatetime | None
    last_success_at: AwareDatetime | None
    last_published_at: AwareDatetime | None
    error_message: str | None


async def fetch_weather(
    request: Request, sql: str, *parameters: str
) -> list[asyncpg.Record]:
    pool = request.app.state.weather_pool
    if pool is None:
        raise HTTPException(status_code=503, detail="Weather database is unavailable")

    try:
        async with pool.acquire(timeout=ACQUIRE_TIMEOUT_SECONDS) as connection:
            return await connection.fetch(
                sql, *parameters, timeout=QUERY_TIMEOUT_SECONDS
            )
    except (OSError, ValueError, asyncpg.InterfaceError, asyncpg.PostgresError) as exc:
        LOGGER.warning("Weather database request failed (%s)", type(exc).__name__)
        raise HTTPException(
            status_code=503, detail="Weather database is unavailable"
        ) from None


@router.get("/cities")
async def list_cities(request: Request) -> CitiesResponse:
    rows = await fetch_weather(
        request,
        """
        SELECT city_id, city_name, latitude, longitude, timezone
        FROM weather_streaming.cities
        ORDER BY city_name, city_id
        """,
    )
    return CitiesResponse(items=[City(**row) for row in rows])


@router.get("/cities/{city_id}/hourly")
async def get_hourly(request: Request, city_id: str) -> HourlyResponse:
    rows = await fetch_weather(request, HOURLY_SQL, city_id)
    if not rows:
        raise HTTPException(status_code=404, detail="Weather city not found")
    return HourlyResponse(
        city_id=city_id,
        date=rows[0]["today"],
        items=[
            HourlyForecast(**row) for row in rows if row["forecast_time"] is not None
        ],
    )


@router.get("/cities/{city_id}/daily")
async def get_daily(request: Request, city_id: str) -> DailyResponse:
    rows = await fetch_weather(request, DAILY_SQL, city_id)
    if not rows:
        raise HTTPException(status_code=404, detail="Weather city not found")
    return DailyResponse(
        city_id=city_id,
        start_date=rows[0]["start_date"],
        end_date=rows[0]["end_date"],
        items=[
            DailyForecast(**row) for row in rows if row["forecast_date"] is not None
        ],
    )


@router.get("/cities/{city_id}/ingestion-status")
async def get_ingestion_status(request: Request, city_id: str) -> IngestionStatus:
    rows = await fetch_weather(
        request,
        """
        SELECT city_id, status, last_checked_at, last_success_at, last_published_at,
               CASE WHEN status = 'error' THEN 'Weather ingestion failed' END
                   AS error_message
        FROM weather_streaming.ingestion_status
        WHERE city_id = $1
        """,
        city_id,
    )
    if not rows:
        raise HTTPException(status_code=404, detail="Weather city not found")
    return IngestionStatus(**rows[0])
