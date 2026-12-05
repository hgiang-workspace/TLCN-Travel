"""Reusable analytical recipes over business Facts, never one table per chart."""

import re

from travel_intelligence.gold.conformed_compact_contracts import (
    CALENDARS,
    KEYS,
    NAMESPACE,
)


def business_queries(pins: dict, release: str) -> dict[str, str]:
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", release) or set(pins) != set(KEYS):
        raise ValueError("Expected complete business release pins")
    ctes = []
    for name in KEYS:
        pin = pins[name]
        if (
            pin["table"] != f"travel.{NAMESPACE}.{name}"
            or not isinstance(pin["snapshot_id"], str)
            or not re.fullmatch(r"[1-9][0-9]{0,18}", pin["snapshot_id"])
            or int(pin["snapshot_id"]) > 9223372036854775807
        ):
            raise ValueError("Invalid business query snapshot pin")
        scope = "" if name in CALENDARS else f" WHERE release_id = '{release}'"
        ctes.append(
            f"{name} AS (SELECT * FROM {pin['table']} "
            f"FOR VERSION AS OF {pin['snapshot_id']}{scope})"
        )
    queries = {
        "search_monthly": """
            SELECT f.*, d.calendar_date AS period_start, k.keyword_text,
                   g.geo_id, g.geo_name
            FROM fact_search_interest_monthly f
            JOIN dim_date d ON f.period_start_date_sk = d.date_sk
            JOIN dim_keyword k ON f.keyword_sk = k.keyword_sk
            LEFT JOIN dim_geography g ON f.target_geography_sk = g.geography_sk
        """,
        "event_context": """
            SELECT e.*, s.calendar_date AS start_date, z.calendar_date AS end_date,
                   g.geo_id, g.geo_name
            FROM dim_event e
            LEFT JOIN dim_geography g ON e.venue_geography_sk = g.geography_sk
            JOIN dim_date s ON e.start_date_sk = s.date_sk
            JOIN dim_date z ON e.end_date_sk = z.date_sk
        """,
        "weather_monthly": """
            SELECT f.*, d.calendar_date AS period_start
            FROM fact_weather_monthly f
            JOIN dim_date d ON f.period_start_date_sk = d.date_sk
        """,
        "place_observations": """
            SELECT f.*, p.place_name_raw, p.place_type_raw, p.address_raw,
                   s.source_id, g.geo_id, g.geo_name
            FROM fact_place_observation f
            JOIN dim_source_place p ON f.source_place_sk = p.source_place_sk
            JOIN dim_source s ON f.source_sk = s.source_sk
            LEFT JOIN dim_geography g ON f.geography_sk = g.geography_sk
        """,
        "review_corpus": """
            SELECT f.*, p.place_name_raw, g.geo_id, g.geo_name
            FROM fact_review_corpus_snapshot f
            JOIN dim_source_place p ON f.source_place_sk = p.source_place_sk
            LEFT JOIN dim_geography g ON f.geography_sk = g.geography_sk
        """,
        "review_aspects": """
            SELECT f.*, a.aspect_code, a.aspect_name
            FROM fact_review_aspect_snapshot f
            JOIN dim_aspect a ON f.aspect_sk = a.aspect_sk
        """,
        "transport_offers": """
            SELECT f.*, o.operator_display_name
            FROM fact_transport_offer_snapshot f
            LEFT JOIN dim_operator o ON f.operator_sk = o.operator_sk
        """,
        "video_observations": """
            SELECT f.*, v.platform, v.source_video_id, v.content_url
            FROM fact_video_observation f
            JOIN dim_video v ON f.video_sk = v.video_sk
        """,
        "video_latest": """
            SELECT * FROM (
                SELECT f.*, row_number() OVER (
                    PARTITION BY video_sk ORDER BY observed_at_utc DESC,
                    source_observation_id DESC
                ) AS observation_rank
                FROM fact_video_observation f
            ) ranked WHERE observation_rank = 1
        """,
        "comment_occurrences": """
            SELECT f.*, v.content_url, v.platform, v.source_video_id
            FROM fact_comment_occurrence f
            JOIN dim_video v ON f.video_sk = v.video_sk
        """,
    }
    prefix = "WITH " + ",\n".join(ctes) + "\n"
    return {name: prefix + query.strip() for name, query in queries.items()}


EXPECTED_QUERY_COUNTS = {
    "search_monthly": 5248,
    "event_context": 58,
    "weather_monthly": 5166,
    "place_observations": 6855,
    "review_corpus": 4000,
    "review_aspects": 12176,
    "transport_offers": 338,
    "video_observations": 3353,
    "video_latest": 3089,
    "comment_occurrences": 13241,
}


def query_verification_sql(pins: dict, release: str) -> str:
    return (
        "\nUNION ALL\n".join(
        f"SELECT '{name}' AS query_name, count(*) AS records "
        f"FROM ({sql}) business_projection"
            for name, sql in business_queries(pins, release).items()
        )
        + ";"
    )
