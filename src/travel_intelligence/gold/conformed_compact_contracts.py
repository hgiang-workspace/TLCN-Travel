"""Business-process Gold: shared dimensions, reusable Facts, event context."""

import re

from travel_intelligence.gold.conformed_lean_contracts import KEYS as V2_KEYS
from travel_intelligence.gold.conformed_lean_contracts import (
    REFERENCES as V2_REFERENCES,
)
from travel_intelligence.gold.conformed_lean_contracts import TABLES as V2_TABLES
from travel_intelligence.gold.contracts import GoldTable

VERSION = "gold-conformed-b2b-v3"
NAMESPACE = "gold_candidate_conformed_v3"
CALENDARS = {"dim_date"}
OMITTED = {"dim_weather_point", "dim_trends_request", "fact_event_occurrence"}
WEATHER = "fact_weather_monthly"
TRENDS = "fact_search_interest_monthly"
EVENT = "dim_event"
COMMENTS = "fact_comment_occurrence"
EVENT_CONTEXT_FIELDS = (
    "source_occurrence_id",
    "venue_geography_sk",
    "geography_mapping_status",
    "start_date_sk",
    "end_date_sk",
    "collected_date_sk",
    "date_precision_status",
    "time_basis",
    "source_record_sk",
)
BUSINESS_GRAINS = {
    TRENDS: ("normalization_group", "period_start_date_sk"),
    WEATHER: ("source_point_id", "weather_request_id", "period_start_date_sk"),
    "fact_place_observation": ("source_sk", "source_place_sk", "source_observation_id"),
    "fact_review_corpus_snapshot": ("source_sk", "source_place_sk", "corpus_id"),
    "fact_review_aspect_snapshot": (
        "source_place_sk",
        "corpus_id",
        "aspect_sk",
        "enrichment_generation_id",
    ),
    "fact_transport_offer_snapshot": ("source_sk", "source_offer_id"),
    "fact_video_observation": ("source_sk", "video_sk", "source_observation_id"),
    COMMENTS: ("source_sk", "source_comment_sk"),
}


def definitions(table):
    return {
        raw.strip().split()[0]: raw.strip()
        for raw in re.split(r",\s*(?![^()]*\))", table.columns_sql)
    }


_v2 = {t.name: t for t in V2_TABLES}
POINT_FIELDS = (
    "source_point_id",
    "location_label_raw",
    "requested_latitude",
    "requested_longitude",
    "returned_latitude",
    "returned_longitude",
    "source_timezone",
    "coordinate_basis",
)
REQUEST_FIELDS = (
    "normalization_group",
    "request_start",
    "request_end",
    "search_geo_raw",
    "search_property",
    "category_code",
    "timezone_minutes",
    "normalization_scope",
    "search_area_geography_sk",
    "request_fingerprint",
)


def compact_contract(table):
    fields = definitions(table)
    grain = table.grain
    if table.name == WEATHER:
        fields.pop("weather_point_sk")
        point = definitions(_v2["dim_weather_point"])
        fields.update({k: point[k] for k in POINT_FIELDS})
        grain = "release x source point x weather request context x month"
    elif table.name == TRENDS:
        fields.pop("request_sk")
        request = definitions(_v2["dim_trends_request"])
        fields.update({k: request[k] for k in REQUEST_FIELDS})
        grain = "release x normalization group x month"
    elif table.name == EVENT:
        occurrence = definitions(_v2["fact_event_occurrence"])
        fields.update({k: occurrence[k] for k in EVENT_CONTEXT_FIELDS})
        grain = "release x source event occurrence (context for analytical Facts)"
    return GoldTable(table.name, grain, ", ".join(fields.values()), table.partition_sql)


COMMENT_TABLE = GoldTable(
    COMMENTS,
    "release x source-scoped deduplicated comment occurrence (not unique people)",
    """comment_occurrence_sk STRING NOT NULL, source_sk STRING NOT NULL,
    video_sk STRING NOT NULL, source_comment_sk STRING NOT NULL,
    source_comment_key STRING NOT NULL, source_comment_id_raw STRING,
    comment_text STRING NOT NULL, author_raw STRING, dedup_basis STRING NOT NULL,
    comment_count BIGINT NOT NULL, posted_time_status STRING NOT NULL,
    evidence_observation_ids ARRAY<STRING>, source_video_sk STRING NOT NULL,
    bronze_source_record_id STRING, bronze_source_row_index BIGINT,
    bronze_batch_id STRING, bronze_manifest_key STRING,
    bronze_manifest_sha256 STRING, bronze_parquet_key STRING,
    bronze_parquet_sha256 STRING,
    release_id STRING NOT NULL, gold_run_id STRING NOT NULL,
    contract_version STRING NOT NULL, config_fingerprint STRING NOT NULL,
    source_release_id STRING NOT NULL, built_at TIMESTAMP NOT NULL""",
    "release_id",
)
TABLES = (
    *tuple(compact_contract(t) for t in V2_TABLES if t.name not in OMITTED),
    COMMENT_TABLE,
)
KEYS = {name: key for name, key in V2_KEYS.items() if name not in OMITTED}
KEYS[COMMENTS] = ("release_id", "comment_occurrence_sk")
REFERENCES = [
    ref for ref in V2_REFERENCES if ref[0] not in OMITTED and ref[2] not in OMITTED
]
REFERENCES.append((TRENDS, "search_area_geography_sk", "dim_geography", "geography_sk"))
REFERENCES.extend(
    (EVENT, local, parent, remote)
    for child, local, parent, remote in V2_REFERENCES
    if child == "fact_event_occurrence" and local not in {"event_sk", "source_sk"}
)
REFERENCES.extend(
    (
        (COMMENTS, "source_sk", "dim_source", "source_sk"),
        (COMMENTS, "video_sk", "dim_video", "video_sk"),
    )
)
