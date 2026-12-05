"""Business-grain projections reused by charts, with no chart-specific Facts."""

from travel_intelligence.common.analytics_release import AnalyticsRelease


def relation(kind: str, release: AnalyticsRelease) -> tuple[str, list]:
    compact = release.backend in {"conformed_v3", "conformed_v5"}
    groups = {
        "weather": ["fact_weather_monthly", "dim_date"],
        "trends": [
            "fact_search_interest_monthly",
            "dim_keyword",
            "dim_geography",
            "dim_date",
        ],
        "events": (
            ["dim_event", "dim_geography", "dim_date"]
            if compact
            else ["fact_event_occurrence", "dim_event", "dim_geography", "dim_date"]
        ),
    }
    names = list(groups[kind])
    if not compact and kind != "events":
        names.append("dim_weather_point" if kind == "weather" else "dim_trends_request")
    ctes, parameters = [], []
    for name in names:
        query = f"SELECT * FROM {release.namespace}.{name} FOR VERSION AS OF ?"
        parameters.append(int(release.snapshots()[name]))
        if name != "dim_date":
            query += " WHERE release_id = ?"
            parameters.append(release.release_id)
        ctes.append(f"{name} AS ({query})")
    if kind == "weather":
        point = "f" if compact else "p"
        point_join = (
            ""
            if compact
            else """
            JOIN dim_weather_point p ON f.weather_point_sk = p.weather_point_sk
                AND f.release_id = p.release_id
        """
        )
        projection = f"""
            SELECT f.weather_month_sk, {point}.source_point_id AS source_point_sk,
                {point}.location_label_raw, {point}.requested_latitude AS latitude,
                {point}.requested_longitude AS longitude, {point}.source_timezone,
                d.calendar_date AS period_start, f.weather_request_id,
                f.temperature_mean_c, f.rain_sum_mm, f.expected_days,
                f.available_days, f.valid_temperature_days, f.valid_rain_days,
                f.month_complete, f.temperature_unit, f.rain_unit
            FROM fact_weather_monthly f
            JOIN dim_date d ON f.period_start_date_sk = d.date_sk {point_join}
        """
    elif kind == "trends":
        request = "f" if compact else "r"
        request_join = (
            ""
            if compact
            else """
            JOIN dim_trends_request r ON f.request_sk = r.request_sk
                AND f.release_id = r.release_id
        """
        )
        projection = f"""
            SELECT d.calendar_date AS period_start, f.interest_score,
                g.geo_id, g.geo_name, k.keyword_text AS keyword,
                {request}.search_geo_raw AS search_geo,
                {request}.normalization_group, {request}.request_start,
                {request}.request_end, f.source_is_partial
            FROM fact_search_interest_monthly f
            JOIN dim_date d ON f.period_start_date_sk = d.date_sk
            JOIN dim_keyword k ON f.keyword_sk = k.keyword_sk
                AND f.release_id = k.release_id
            LEFT JOIN dim_geography g ON f.target_geography_sk = g.geography_sk
                AND f.release_id = g.release_id {request_join}
        """
    elif compact:
        projection = """
            SELECT e.source_occurrence_id AS event_sk,
                e.event_sk AS event_occurrence_sk,
                g.geo_id, e.event_name, e.event_type_raw,
                e.description_raw AS description, e.location_raw, e.source_url,
                s.calendar_date AS start_date, z.calendar_date AS end_date,
                s.month_start AS start_month, z.month_start AS end_month,
                e.date_precision_status AS date_precision, e.geography_mapping_status
            FROM dim_event e
            JOIN dim_geography g ON e.venue_geography_sk = g.geography_sk
                AND e.release_id = g.release_id
            JOIN dim_date s ON e.start_date_sk = s.date_sk
            JOIN dim_date z ON e.end_date_sk = z.date_sk
            WHERE e.geography_mapping_status = 'source_label_reporting_only'
        """
    else:
        projection = """
            SELECT f.source_occurrence_id AS event_sk, f.event_occurrence_sk,
                g.geo_id, e.event_name, e.event_type_raw,
                e.description_raw AS description, e.location_raw, e.source_url,
                s.calendar_date AS start_date, z.calendar_date AS end_date,
                s.month_start AS start_month, z.month_start AS end_month,
                f.date_precision_status AS date_precision, f.geography_mapping_status
            FROM fact_event_occurrence f
            JOIN dim_event e ON f.event_sk = e.event_sk AND f.release_id = e.release_id
            JOIN dim_geography g ON f.venue_geography_sk = g.geography_sk
                AND f.release_id = g.release_id
            JOIN dim_date s ON f.start_date_sk = s.date_sk
            JOIN dim_date z ON f.end_date_sk = z.date_sk
            WHERE f.geography_mapping_status = 'source_label_reporting_only'
        """
    return "(WITH " + ",\n".join(ctes) + projection + ") business_rows", parameters
