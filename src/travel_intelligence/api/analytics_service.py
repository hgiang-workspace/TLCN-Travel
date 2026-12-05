"""Search-centred analytics: preserve one monthly score and attach event lists."""

import calendar
from datetime import date

from travel_intelligence.api.analytics_sources import relation
from travel_intelligence.api.database import GoldReadinessError, ReadOnlyDatabase
from travel_intelligence.common.analytics_release import AnalyticsRelease


def day(value: date | str) -> date:
    if type(value) is date:
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError as exc:
            raise GoldReadinessError("Invalid source calendar DATE") from exc
    raise GoldReadinessError("Expected source calendar DATE")


def month_index(value: date | str) -> int:
    value = day(value)
    return value.year * 12 + value.month - 1


def month_start(index: int) -> date:
    return date(index // 12, index % 12 + 1, 1)


def event_window(events: list[dict], padding: int) -> list[date]:
    if not events:
        return []
    first = min(month_index(e["start_date"]) for e in events) - padding
    last = max(month_index(e["end_date"]) for e in events) + padding
    if last - first > 240:
        raise GoldReadinessError("Event display window exceeds supported range")
    return [month_start(i) for i in range(first, last + 1)]


def index_months(rows: list[dict]) -> dict[date, dict]:
    result = {}
    for row in rows:
        period = day(row["period_start"])
        if period.day != 1 or period in result:
            raise GoldReadinessError("Ambiguous source monthly grain")
        result[period] = row
    return result


def validate_events(events: list[dict]) -> None:
    seen = set()
    for row in events:
        key = row["event_occurrence_sk"]
        if key in seen or day(row["end_date"]) < day(row["start_date"]):
            raise GoldReadinessError("Ambiguous event occurrence grain")
        seen.add(key)


def attach_months(
    periods: list[date],
    search: dict[date, dict],
    weather: dict[date, dict],
    events: list[dict],
) -> list[dict]:
    validate_events(events)
    items = []
    for period in periods:
        end = period.replace(day=calendar.monthrange(period.year, period.month)[1])
        matches = [
            e
            for e in events
            if day(e["start_date"]) <= end and day(e["end_date"]) >= period
        ]
        trend, climate = search.get(period), weather.get(period)
        items.append(
            {
                "period_start": period,
                "month": period.strftime("%Y-%m"),
                "month_index": month_index(period),
                "interest_score": trend["interest_score"] if trend else None,
                "temperature_mean_c": climate["temperature_mean_c"]
                if climate
                else None,
                "rain_sum_mm": climate["rain_sum_mm"] if climate else None,
                "has_search_observation": trend is not None,
                "has_weather_observation": climate is not None,
                "events": matches,
                "event_count": len(matches),
            }
        )
    return items


class BusinessAnalytics:
    def __init__(self, database: ReadOnlyDatabase, release: AnalyticsRelease):
        self.database, self.release = database, release

    def fetch(self, kind, where="", parameters=()):
        source, pins = relation(kind, self.release)
        return self.database.fetch_all(
            f"SELECT * FROM {source}" + where,
            [*pins, *parameters],
        )

    def events(self, geo_id: str | None = None) -> list[dict]:
        rows = self.fetch(
            "events", " WHERE geo_id = ?" if geo_id else "", [geo_id] if geo_id else []
        )
        validate_events(rows)
        return sorted(
            rows, key=lambda r: (day(r["start_date"]), r["event_name"], r["event_sk"])
        )

    def metadata(self):
        return {
            **self.release.metadata(),
            "association_basis": "temporal_overlap_by_reported_geography",
            "date_scope": "source_reported_dates_precision_unverified",
            "weather_comparison_basis": "explicit_source_point_selection",
            "cross_keyword_comparison_allowed": False,
        }

    def search_monthly(
        self,
        group: str,
        point: str | None = None,
        year: int | None = None,
        event_padding: int | None = None,
    ) -> dict:
        rows = self.fetch(
            "trends", " WHERE normalization_group = ? ORDER BY period_start", [group]
        )
        search = index_months(rows)
        geographies = {r["geo_id"] for r in rows}
        if len(geographies) > 1:
            raise GoldReadinessError("A normalization group mixes target geography")
        geo = next(iter(geographies), None)
        events = self.events(geo) if geo else []
        weather = (
            index_months(
                self.fetch(
                    "weather",
                    " WHERE source_point_sk = ? ORDER BY period_start",
                    [point],
                )
            )
            if point
            else {}
        )
        periods = (
            event_window(events, event_padding)
            if event_padding is not None and events
            else sorted(search)
        )
        if year is not None:
            periods = [p for p in periods if p.year == year]
        items = attach_months(periods, search, weather, events)
        return {
            "items": items,
            "point_count": len(items),
            "events": events,
            "event_count": len(events),
            "geo_id": geo,
            "normalization_group": group,
            "source_point_sk": point,
            "source_series": rows[0] if rows else None,
            **self.metadata(),
        }

    def weather_events(self, point: str, geo_id: str, padding: int = 3) -> dict:
        weather = index_months(
            self.fetch(
                "weather", " WHERE source_point_sk = ? ORDER BY period_start", [point]
            )
        )
        events = self.events(geo_id)
        periods = event_window(events, padding) if events else sorted(weather)
        items = attach_months(periods, {}, weather, events)
        return {
            "items": items,
            "point_count": len(items),
            "events": events,
            "event_count": len(events),
            "source_point_sk": point,
            "geo_id": geo_id,
            "padding_months": padding,
            **self.metadata(),
        }

    def verify(self):
        for kind, key, expected, groups in (
            ("weather", "source_point_sk", 5166, 63),
            ("trends", "normalization_group", 5248, 64),
            ("events", "event_occurrence_sk", 57, 14),
        ):
            source, params = relation(kind, self.release)
            natural = key if kind == "events" else f"ROW({key}, period_start)"
            group = "geo_id" if kind == "events" else key
            rows = self.database.fetch_all(
                "SELECT count(*) AS row_count, "
                f"count(DISTINCT {natural}) AS unique_keys, "
                f"count(DISTINCT {group}) AS group_count FROM {source}",
                params,
            )
            if len(rows) != 1 or rows[0] != {
                "row_count": expected,
                "unique_keys": expected,
                "group_count": groups,
            }:
                raise GoldReadinessError("Business analytics source readiness mismatch")
