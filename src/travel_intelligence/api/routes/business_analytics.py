"""Compose pinned fact aggregates without multiplying rows across events."""

from datetime import date
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.events import events as read_events
from travel_intelligence.api.routes.trends import monthly as read_trends
from travel_intelligence.api.routes.weather import monthly as read_weather
from travel_intelligence.gold.dashboard_current import fingerprint

router = APIRouter(prefix="/api/v1/analytics", tags=["dashboard analytics"])
GROUP = Annotated[str, Query(pattern=r"^[0-9a-f]{64}$")]
POINT = Annotated[str, Query(pattern=r"^sha256:[0-9a-f]{64}$")]


def index(value):
    stamp = str(value)
    return int(stamp[:4]) * 12 + int(stamp[5:7]) - 1


def event_rows(payload):
    return [
        {
            **r,
            "event_occurrence_sk": r["event_sk"],
            "geography_mapping_status": "mapped" if r["geo_id"] else "unmapped",
        }
        for r in payload["items"]
    ]


def calendar_rows(search, weather, events, first=None, last=None):
    def by_month(rows):
        output = {}
        for row in rows:
            key = index(row["period_start"])
            if key in output:
                raise HTTPException(503, "Ambiguous monthly fact keys")
            output[key] = row
        return output

    searches, forecasts = by_month(search), by_month(weather)
    if first is None:
        keys = sorted(set(searches) | set(forecasts))
        if not keys:
            return []
        first, last = keys[0], keys[-1]
    if last - first > 2400:
        raise HTTPException(503, "Dashboard time range is too large")
    result = []
    for key in range(first, last + 1):
        s, w = searches.get(key), forecasts.get(key)
        related = [
            e for e in events if index(e["start_date"]) <= key <= index(e["end_date"])
        ]
        month = date(key // 12, key % 12 + 1, 1)
        result.append(
            {
                "period_start": month,
                "month": month.strftime("%Y-%m"),
                "month_index": key,
                "interest_score": s["interest_score"] if s else None,
                "temperature_mean_c": w["temperature_mean_c"] if w else None,
                "rain_sum_mm": w["rain_sum_mm"] if w else None,
                "has_search_observation": s is not None,
                "has_weather_observation": w is not None,
                "events": related,
                "event_count": len(related),
            }
        )
    return result


def response(items, events, releases):
    versions = {
        k: {key: payload.get(key) for key in ("gold_build_id", "gold_snapshot_id")}
        for k, payload in releases.items()
    }
    return {
        "items": items,
        "point_count": len(items),
        "events": events,
        "event_count": len(events),
        "gold_release_id": "sha256:" + fingerprint(versions),
        "input_releases": versions,
        "serving_backend": "trino",
        "missing_months_are_null": True,
    }


@router.get("/events")
def events(request: Request):
    payload = read_events(request, None)
    rows = event_rows(payload)
    return {
        **payload,
        "items": rows,
        "gold_release_id": payload["gold_build_id"],
        "serving_backend": "trino",
    }


@router.get("/search-monthly")
def search_monthly(
    request: Request,
    normalization_group: GROUP,
    source_point_sk: POINT | None = None,
    event_padding: Annotated[int | None, Query(ge=0, le=12)] = None,
):
    search = read_trends(request, normalization_group)
    rows = search["items"]
    releases = {"search": search}
    if not rows:
        return response([], [], releases)
    geographies = {r["geo_id"] for r in rows}
    if len(geographies) != 1:
        raise HTTPException(503, "Search series belongs to multiple geographies")
    geo = next(iter(geographies))
    event_payload = read_events(request, geo)
    related = event_rows(event_payload)
    releases["events"] = event_payload
    weather = []
    if source_point_sk:
        payload = read_weather(request, source_point_sk, None)
        weather = payload["items"]
        releases["weather"] = payload
    first, last = (
        min(index(r["period_start"]) for r in rows),
        max(index(r["period_start"]) for r in rows),
    )
    if event_padding is not None and related:
        first = min(first, min(index(e["start_date"]) for e in related) - event_padding)
        last = max(last, max(index(e["end_date"]) for e in related) + event_padding)
    related = [
        e
        for e in related
        if index(e["start_date"]) <= last and index(e["end_date"]) >= first
    ]
    return response(
        calendar_rows(rows, weather, related, first, last), related, releases
    )


@router.get("/weather-events")
def weather_events(
    request: Request,
    source_point_sk: POINT,
    geo_id: Annotated[str, Query(min_length=1, max_length=160)],
    padding_months: Annotated[int, Query(ge=0, le=12)] = 3,
):
    event_payload = read_events(request, geo_id)
    related = event_rows(event_payload)
    weather = read_weather(request, source_point_sk, None)
    rows = []
    if related:
        first = min(index(e["start_date"]) for e in related) - padding_months
        last = max(index(e["end_date"]) for e in related) + padding_months
        rows = calendar_rows([], weather["items"], related, first, last)
    return response(rows, related, {"events": event_payload, "weather": weather})
