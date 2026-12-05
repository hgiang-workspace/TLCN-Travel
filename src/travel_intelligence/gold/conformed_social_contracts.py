"""Atomic TikTok video contracts from the reviewed conformed proposal."""

from travel_intelligence.gold.conformed_contracts import LINEAGE
from travel_intelligence.gold.conformed_events_contracts import KEYS as EVENT_KEYS
from travel_intelligence.gold.conformed_events_contracts import (
    REFERENCES as EVENT_REFERENCES,
)
from travel_intelligence.gold.conformed_events_contracts import TABLES as EVENT_TABLES
from travel_intelligence.gold.contracts import GoldTable

VERSION = "gold-conformed-m3-videos-v1"
SOCIAL_TABLES = (
    GoldTable(
        "dim_video",
        "release x platform x native video identity",
        f"""video_sk STRING NOT NULL, source_sk STRING NOT NULL,
        platform STRING NOT NULL, source_video_id STRING NOT NULL,
        description_raw STRING, author_raw STRING, hashtags ARRAY<STRING>,
        content_url STRING, posted_at_utc TIMESTAMP, posted_date_raw STRING,
        posted_time_status STRING NOT NULL, {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "bridge_video_keyword",
        "release x video x native collection keyword ID",
        f"""video_keyword_sk STRING NOT NULL, video_sk STRING NOT NULL,
        keyword_sk STRING NOT NULL, source_sk STRING NOT NULL,
        source_keyword_id STRING NOT NULL, search_target_geography_sk STRING,
        target_label_raw STRING, geography_mapping_status STRING NOT NULL,
        province_role STRING NOT NULL, {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "fact_video_observation",
        "release x video x source observation",
        f"""video_observation_sk STRING NOT NULL, source_sk STRING NOT NULL,
        video_sk STRING NOT NULL, source_observation_id STRING NOT NULL,
        observed_date_sk INT, observed_at_utc TIMESTAMP NOT NULL,
        time_basis STRING NOT NULL, like_count BIGINT, reported_comment_count BIGINT,
        share_count BIGINT, view_count BIGINT, counters_valid BOOLEAN NOT NULL,
        source_record_sk STRING NOT NULL, {LINEAGE}""",
        "release_id",
    ),
)
TABLES = (*EVENT_TABLES, *SOCIAL_TABLES)
KEYS = {
    **EVENT_KEYS,
    "dim_video": ("release_id", "video_sk"),
    "bridge_video_keyword": ("release_id", "video_keyword_sk"),
    "fact_video_observation": ("release_id", "video_observation_sk"),
}
REFERENCES = [
    *EVENT_REFERENCES,
    ("dim_video", "source_sk", "dim_source", "source_sk"),
    ("bridge_video_keyword", "video_sk", "dim_video", "video_sk"),
    ("bridge_video_keyword", "keyword_sk", "dim_keyword", "keyword_sk"),
    ("bridge_video_keyword", "source_sk", "dim_source", "source_sk"),
    (
        "bridge_video_keyword",
        "search_target_geography_sk",
        "dim_geography",
        "geography_sk",
    ),
    ("fact_video_observation", "source_sk", "dim_source", "source_sk"),
    ("fact_video_observation", "video_sk", "dim_video", "video_sk"),
    ("fact_video_observation", "observed_date_sk", "dim_date", "date_sk"),
]
