"""Reusable V4 recipes with native identities and no removed-dimension joins."""

import re

from travel_intelligence.gold.conformed_business_queries import EXPECTED_QUERY_COUNTS
from travel_intelligence.gold.conformed_slim_contracts import CALENDARS, KEYS, NAMESPACE


def relations(pins, release):
    if set(pins) != set(KEYS) or not re.fullmatch(r"sha256:[0-9a-f]{64}", release):
        raise ValueError("Expected complete V4 pins")
    result = {}
    for name, pin in pins.items():
        if (
            pin["table"] != f"travel.{NAMESPACE}.{name}"
            or not isinstance(pin["snapshot_id"], str)
            or not re.fullmatch(r"[1-9][0-9]{0,18}", pin["snapshot_id"])
            or int(pin["snapshot_id"]) > 9223372036854775807
        ):
            raise ValueError("Invalid V4 query snapshot")
        where = "" if name in CALENDARS else f" WHERE release_id = '{release}'"
        result[name] = (
            f"(SELECT * FROM {pin['table']} "
            f"FOR VERSION AS OF {pin['snapshot_id']}{where})"
        )
    return result


def business_queries(pins, release):
    source = relations(pins, release)
    prefix = "WITH " + ",\n".join(f"{name} AS {source[name]}" for name in KEYS) + "\n"
    bodies = {
        "search_monthly": """SELECT f.*, d.calendar_date AS period_start,
            k.keyword_text, g.geo_id, g.geo_name
            FROM fact_search_interest_monthly f
            JOIN dim_date d ON f.period_start_date_sk = d.date_sk
            JOIN dim_keyword k ON f.keyword_sk = k.keyword_sk
            LEFT JOIN dim_geography g ON f.target_geography_sk = g.geography_sk""",
        "event_context": """SELECT e.*, s.calendar_date AS start_date,
            z.calendar_date AS end_date, g.geo_id, g.geo_name
            FROM dim_event e
            LEFT JOIN dim_geography g ON e.venue_geography_sk = g.geography_sk
            JOIN dim_date s ON e.start_date_sk = s.date_sk
            JOIN dim_date z ON e.end_date_sk = z.date_sk""",
        "weather_monthly": """SELECT f.*, d.calendar_date AS period_start
            FROM fact_weather_monthly f
            JOIN dim_date d ON f.period_start_date_sk = d.date_sk""",
        "place_observations": """SELECT f.*, s.source_id, g.geo_id, g.geo_name
            FROM fact_place_observation f JOIN dim_source s ON f.source_sk = s.source_sk
            LEFT JOIN dim_geography g ON f.geography_sk = g.geography_sk""",
        "review_corpus": """SELECT f.*, g.geo_id, g.geo_name
            FROM fact_review_corpus_snapshot f
            LEFT JOIN dim_geography g ON f.geography_sk = g.geography_sk""",
        "review_aspects": """SELECT f.*, a.aspect_code, a.aspect_name
            FROM fact_review_aspect_snapshot f
            JOIN dim_aspect a ON f.aspect_sk = a.aspect_sk""",
        "transport_offers": """SELECT f.*, o.operator_display_name
            FROM fact_transport_offer_snapshot f
            LEFT JOIN dim_operator o ON f.operator_sk = o.operator_sk""",
        "video_observations": """SELECT f.*, f.video_content_url AS content_url
            FROM fact_video_observation f""",
        "video_latest": """SELECT * FROM (
            SELECT f.*, row_number() OVER (
                PARTITION BY source_sk, platform, source_video_id
                ORDER BY observed_at_utc DESC, source_observation_id DESC
            ) AS observation_rank FROM fact_video_observation f
            ) ranked WHERE observation_rank = 1""",
        "comment_occurrences": """SELECT f.*, f.video_content_url AS content_url
            FROM fact_comment_occurrence f""",
    }
    return {name: prefix + body for name, body in bodies.items()}


def verification_queries(pins, release):
    queries = business_queries(pins, release)
    if set(queries) != set(EXPECTED_QUERY_COUNTS):
        raise ValueError("Incomplete business recipes")
    counts = (
        "\nUNION ALL\n".join(
            f"SELECT '{name}' AS query_name, count(*) AS records "
            f"FROM ({sql}) business_projection"
            for name, sql in queries.items()
        )
        + ";"
    )
    r = relations(pins, release)
    video = (
        "(SELECT DISTINCT source_sk, platform, source_video_id "
        f"FROM {r['fact_video_observation']} x)"
    )
    place = (
        "(SELECT DISTINCT source_sk, source_place_key "
        f"FROM {r['fact_place_observation']} x)"
    )
    corpus = (
        "(SELECT DISTINCT source_sk, source_place_key, corpus_id "
        f"FROM {r['fact_review_corpus_snapshot']} x)"
    )
    checks = []
    for child in ("bridge_video_keyword", "fact_comment_occurrence"):
        checks.append(
            f"SELECT '{child}.native_video_identity' AS reference_name, "
            f"count_if(p.source_video_id IS NULL) AS orphan_keys FROM {r[child]} c "
            f"LEFT JOIN {video} p ON c.source_sk=p.source_sk "
            "AND c.platform=p.platform AND c.source_video_id=p.source_video_id"
        )
    checks.extend(
        (
            "SELECT 'fact_review_corpus_snapshot.source_place_identity' "
            "AS reference_name, count_if(p.source_place_key IS NULL) AS orphan_keys "
            f"FROM {r['fact_review_corpus_snapshot']} c "
            f"LEFT JOIN {place} p ON c.source_sk=p.source_sk "
            "AND c.source_place_key=p.source_place_key",
            "SELECT 'fact_review_aspect_snapshot.source_place_corpus' "
            "AS reference_name, count_if(p.corpus_id IS NULL) AS orphan_keys "
            f"FROM {r['fact_review_aspect_snapshot']} c "
            f"LEFT JOIN {corpus} p ON c.source_sk=p.source_sk "
            "AND c.source_place_key=p.source_place_key AND c.corpus_id=p.corpus_id",
        )
    )
    return queries, counts, "\nUNION ALL\n".join(checks) + ";"
