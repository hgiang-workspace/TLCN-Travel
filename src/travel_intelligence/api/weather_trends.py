"""Pinned Weather/Trends projections and one startup selection for both APIs."""

from __future__ import annotations

import hashlib
import json
import logging
from datetime import date

from fastapi import FastAPI, Request

from travel_intelligence.api.database import GoldReadinessError

RELEASE_ID = "sha256:687933bdf7f8d4107344102651d39fb4daa0d06eab6fd214e9b8a170309d90b8"
NAMESPACE = "travel.gold_candidate_conformed_v2"
SNAPSHOTS = {
    "dim_date": 4470384429829967917,
    "dim_weather_point": 1953454324337491561,
    "dim_trends_request": 6792681730272416042,
    "dim_keyword": 9035585412880702515,
    "dim_geography": 3565110708913903198,
    "fact_weather_monthly": 1680182367385201186,
    "fact_search_interest_monthly": 6837824225246087883,
}
TABLES = {
    "weather": ("fact_weather_monthly", "dim_weather_point", "dim_date"),
    "trends": (
        "fact_search_interest_monthly",
        "dim_trends_request",
        "dim_keyword",
        "dim_geography",
        "dim_date",
    ),
}


def use_conformed(request: Request) -> bool:
    # Standalone routers and an app before lifespan startup keep the old source.
    return getattr(request.app.state, "weather_trends_backend", "legacy") in {
        "conformed_v2",
        "conformed_v3",
        "conformed_v5",
    }


def selected_relation(request: Request, kind: str) -> tuple[str, list]:
    analytics = getattr(request.app.state, "business_analytics", None)
    if analytics is not None:
        from travel_intelligence.api.analytics_sources import relation

        return relation(kind, analytics.release)
    return candidate_relation(kind)


def selected_metadata(request: Request, kind: str) -> dict:
    analytics = getattr(request.app.state, "business_analytics", None)
    if analytics is not None:
        release = analytics.release
        fact = TABLES[kind][0]
        return {
            **release.metadata(),
            "gold_build_id": release.release_id,
            "gold_snapshot_id": release.snapshots()[fact],
        }
    return candidate_metadata(kind)


def candidate_relation(kind: str) -> tuple[str, list]:
    """A fixed, release-scoped relation; user filters are bound by the caller."""
    ctes, parameters = [], []
    for name in TABLES[kind]:
        clause = f"SELECT * FROM {NAMESPACE}.{name} FOR VERSION AS OF ?"
        parameters.append(SNAPSHOTS[name])
        if name != "dim_date":
            clause += " WHERE release_id = ?"
            parameters.append(RELEASE_ID)
        ctes.append(f"{name} AS ({clause})")
    if kind == "weather":
        projection = """
            SELECT f.weather_month_sk, p.source_point_id AS source_point_sk,
                   p.location_label_raw, p.requested_latitude AS latitude,
                   p.requested_longitude AS longitude, p.source_timezone,
                   d.calendar_date AS period_start, f.temperature_mean_c,
                   f.rain_sum_mm, f.expected_days, f.available_days,
                   f.valid_temperature_days, f.valid_rain_days, f.month_complete,
                   f.temperature_unit, f.rain_unit
            FROM fact_weather_monthly f
            JOIN dim_weather_point p ON f.weather_point_sk = p.weather_point_sk
                AND f.release_id = p.release_id
            JOIN dim_date d ON f.period_start_date_sk = d.date_sk
        """
    else:
        projection = """
            SELECT d.calendar_date AS period_start, f.interest_score,
                   g.geo_id, g.geo_name, k.keyword_text AS keyword,
                   r.search_geo_raw AS search_geo, r.normalization_group,
                   r.request_start, r.request_end, f.source_is_partial
            FROM fact_search_interest_monthly f
            JOIN dim_trends_request r ON f.request_sk = r.request_sk
                AND f.release_id = r.release_id
            JOIN dim_keyword k ON f.keyword_sk = k.keyword_sk
                AND f.release_id = k.release_id
            LEFT JOIN dim_geography g ON f.target_geography_sk = g.geography_sk
                AND f.release_id = g.release_id
            JOIN dim_date d ON f.period_start_date_sk = d.date_sk
        """
    return "(WITH " + ",\n".join(ctes) + projection + ") source_rows", parameters


def candidate_metadata(kind: str) -> dict:
    fact = TABLES[kind][0]
    return {
        "gold_build_id": RELEASE_ID,
        "gold_release_id": RELEASE_ID,
        "gold_namespace": NAMESPACE,
        "gold_snapshot_id": str(SNAPSHOTS[fact]),
        "gold_table_snapshots": {name: str(SNAPSHOTS[name]) for name in TABLES[kind]},
    }


def serving_metadata(request: Request) -> dict:
    return {
        "serving_backend": getattr(
            request.app.state, "weather_trends_backend", "legacy"
        ),
        "serving_fallback": getattr(
            request.app.state, "weather_trends_fallback", False
        ),
    }


def weather_month_key(source_point: str, period: date | str) -> str:
    """Preserve the existing API observation ID after the internal SK changes.

    The original weather_month_v1 key hashes a compact JSON string array. Here
    all strings are ASCII (a validated sha256 point ID and an ISO calendar date),
    so this encoding equals the original canonical JSON without an RFC dependency.
    """
    month = period.isoformat() if isinstance(period, date) else period
    body = json.dumps(["weather_month_v1", source_point, month], separators=(",", ":"))
    return "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest()


def initialize_backend(app: FastAPI) -> None:
    """Choose both endpoints together; unavailable new pins retain legacy serving.

    Do not change the choice on an individual request: that could mix sources
    between the two APIs. Runtime query failures retain their existing HTTP 503.
    """
    app.state.weather_trends_backend = "legacy"
    app.state.weather_trends_fallback = False
    requested = app.state.settings.weather_trends_gold_backend
    if requested not in {"legacy", "conformed_v2"}:
        raise ValueError("Unknown Weather/Trends Gold backend")
    if requested == "legacy":
        return
    try:
        for kind, group, expected_rows, expected_groups in (
            ("weather", "source_point_sk", 5166, 63),
            ("trends", "normalization_group", 5248, 64),
        ):
            relation, parameters = candidate_relation(kind)
            rows = app.state.database.fetch_all(
                f"SELECT count(*) AS row_count, "
                f"count(DISTINCT ROW({group}, period_start)) AS unique_keys, "
                f"count(DISTINCT {group}) AS group_count FROM {relation}",
                parameters,
            )
            if len(rows) != 1 or any(
                rows[0].get(key) != expected
                for key, expected in (
                    ("row_count", expected_rows),
                    ("unique_keys", expected_rows),
                    ("group_count", expected_groups),
                )
            ):
                raise GoldReadinessError("Weather/Trends candidate readiness mismatch")
    except GoldReadinessError:
        app.state.weather_trends_fallback = True
        logging.getLogger(__name__).warning(
            "Weather/Trends conformed pins unavailable; retaining both legacy sources"
        )
        return
    app.state.weather_trends_backend = "conformed_v2"
