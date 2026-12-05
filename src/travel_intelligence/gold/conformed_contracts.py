"""M1 conformed candidate contracts. Importing this module never performs DDL."""

from travel_intelligence.gold.contracts import GOLD_TABLE_BY_NAME, GoldTable

NAMESPACE = "gold_candidate_conformed_v1"
CONTRACT_VERSION = "gold-conformed-m1-v1"
LINEAGE = """release_id STRING NOT NULL, gold_run_id STRING NOT NULL,
contract_version STRING NOT NULL, config_fingerprint STRING NOT NULL,
source_release_id STRING NOT NULL, built_at TIMESTAMP NOT NULL"""

TABLES = (
    GOLD_TABLE_BY_NAME["dim_date"],
    GoldTable(
        "dim_month",
        "one calendar month",
        """month_sk INT NOT NULL, month_start DATE NOT NULL,
        calendar_year INT NOT NULL, calendar_quarter INT NOT NULL,
        calendar_month INT NOT NULL, expected_days INT NOT NULL,
        contract_version STRING NOT NULL, built_at TIMESTAMP NOT NULL""",
    ),
    GOLD_TABLE_BY_NAME["dim_source"],
    GoldTable(
        "dim_geography",
        "release x governed geography x geography version",
        GOLD_TABLE_BY_NAME["dim_geography"].columns_sql
        + """,
        geography_version STRING NOT NULL, geo_kind STRING NOT NULL,
        parent_geography_sk STRING, geography_basis STRING NOT NULL""",
        "release_id",
    ),
    GoldTable(
        "dim_keyword",
        "release x literal keyword and normalization policy",
        f"""keyword_sk STRING NOT NULL, keyword_id STRING NOT NULL,
        keyword_text STRING NOT NULL, keyword_kind STRING NOT NULL,
        language_code STRING, normalization_version STRING NOT NULL, {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "dim_trends_request",
        "release x normalization group",
        f"""request_sk STRING NOT NULL, normalization_group STRING NOT NULL,
        keyword_sk STRING NOT NULL, request_start DATE NOT NULL,
        request_end DATE NOT NULL, search_geo_raw STRING NOT NULL,
        search_property STRING NOT NULL, category_code INT NOT NULL,
        timezone_minutes INT NOT NULL, normalization_scope STRING NOT NULL,
        search_area_geography_sk STRING, request_fingerprint STRING NOT NULL,
        {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "dim_weather_point",
        "release x source point",
        f"""weather_point_sk STRING NOT NULL, source_sk STRING NOT NULL,
        source_point_id STRING NOT NULL, location_label_raw STRING NOT NULL,
        requested_latitude DOUBLE NOT NULL, requested_longitude DOUBLE NOT NULL,
        returned_latitude DOUBLE, returned_longitude DOUBLE,
        source_timezone STRING NOT NULL, geography_sk STRING,
        geography_mapping_status STRING NOT NULL, coordinate_basis STRING NOT NULL,
        {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "bridge_geography_alias",
        "release x source x namespace x role x alias",
        f"""mapping_id STRING NOT NULL, source_sk STRING NOT NULL,
        alias_namespace STRING NOT NULL, source_label STRING NOT NULL,
        source_geography_version STRING NOT NULL, role_code STRING NOT NULL,
        geography_sk STRING, mapping_status STRING NOT NULL,
        mapping_method STRING NOT NULL, mapping_version STRING NOT NULL,
        evidence_uri STRING, evidence_hash STRING, {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "fact_search_interest_monthly",
        "release x request x month",
        f"""search_interest_sk STRING NOT NULL, source_sk STRING NOT NULL,
        request_sk STRING NOT NULL, keyword_sk STRING NOT NULL,
        target_geography_sk STRING, geography_mapping_status STRING NOT NULL,
        month_sk INT NOT NULL, collected_date_sk INT,
        collected_at_utc TIMESTAMP, interest_score INT NOT NULL,
        source_is_partial BOOLEAN, period_closed_at_collection BOOLEAN NOT NULL,
        source_observation_id STRING NOT NULL, source_payload_hash STRING NOT NULL,
        {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "fact_weather_monthly",
        "release x point x request context x month",
        f"""weather_month_sk STRING NOT NULL, source_sk STRING NOT NULL,
        weather_point_sk STRING NOT NULL, geography_sk STRING,
        geography_mapping_status STRING NOT NULL, month_sk INT NOT NULL,
        collected_date_sk INT, weather_request_id STRING NOT NULL,
        model_requested STRING NOT NULL, temperature_daily_mean_sum DOUBLE NOT NULL,
        temperature_mean_c DOUBLE NOT NULL, rain_sum_mm DOUBLE NOT NULL,
        expected_days INT NOT NULL, available_days INT NOT NULL,
        valid_temperature_days INT NOT NULL, valid_rain_days INT NOT NULL,
        month_complete BOOLEAN NOT NULL, temperature_unit STRING NOT NULL,
        rain_unit STRING NOT NULL, source_uri STRING NOT NULL, {LINEAGE}""",
        "release_id",
    ),
)
TABLE_BY_NAME = {table.name: table for table in TABLES}
CALENDARS = {"dim_date", "dim_month"}
KEYS = {
    "dim_date": ("date_sk",),
    "dim_month": ("month_sk",),
    "dim_source": ("release_id", "source_sk"),
    "dim_geography": ("release_id", "geography_sk"),
    "dim_keyword": ("release_id", "keyword_sk"),
    "dim_trends_request": ("release_id", "request_sk"),
    "dim_weather_point": ("release_id", "weather_point_sk"),
    "bridge_geography_alias": ("release_id", "mapping_id"),
    "fact_search_interest_monthly": ("release_id", "search_interest_sk"),
    "fact_weather_monthly": ("release_id", "weather_month_sk"),
}

# (child, local field, parent, parent field). Release is also checked by validator.
REFERENCES = (
    ("dim_trends_request", "keyword_sk", "dim_keyword", "keyword_sk"),
    ("dim_trends_request", "search_area_geography_sk", "dim_geography", "geography_sk"),
    ("dim_weather_point", "source_sk", "dim_source", "source_sk"),
    ("dim_weather_point", "geography_sk", "dim_geography", "geography_sk"),
    ("dim_geography", "parent_geography_sk", "dim_geography", "geography_sk"),
    ("bridge_geography_alias", "source_sk", "dim_source", "source_sk"),
    ("bridge_geography_alias", "geography_sk", "dim_geography", "geography_sk"),
    ("fact_search_interest_monthly", "source_sk", "dim_source", "source_sk"),
    ("fact_search_interest_monthly", "request_sk", "dim_trends_request", "request_sk"),
    ("fact_search_interest_monthly", "keyword_sk", "dim_keyword", "keyword_sk"),
    (
        "fact_search_interest_monthly",
        "target_geography_sk",
        "dim_geography",
        "geography_sk",
    ),
    ("fact_search_interest_monthly", "month_sk", "dim_month", "month_sk"),
    ("fact_search_interest_monthly", "collected_date_sk", "dim_date", "date_sk"),
    ("fact_weather_monthly", "source_sk", "dim_source", "source_sk"),
    (
        "fact_weather_monthly",
        "weather_point_sk",
        "dim_weather_point",
        "weather_point_sk",
    ),
    ("fact_weather_monthly", "geography_sk", "dim_geography", "geography_sk"),
    ("fact_weather_monthly", "month_sk", "dim_month", "month_sk"),
    ("fact_weather_monthly", "collected_date_sk", "dim_date", "date_sk"),
)
