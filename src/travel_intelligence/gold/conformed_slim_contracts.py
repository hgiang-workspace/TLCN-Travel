"""V4: source-place and video identities are inline, not separate dimensions."""

from travel_intelligence.gold.conformed_compact_contracts import (
    BUSINESS_GRAINS as PARENT_GRAINS,
)
from travel_intelligence.gold.conformed_compact_contracts import (
    KEYS as PARENT_KEYS,
)
from travel_intelligence.gold.conformed_compact_contracts import (
    REFERENCES as PARENT_REFERENCES,
)
from travel_intelligence.gold.conformed_compact_contracts import (
    TABLES as PARENT_TABLES,
)
from travel_intelligence.gold.conformed_compact_contracts import definitions
from travel_intelligence.gold.contracts import GoldTable

VERSION = "gold-conformed-b2b-v4"
NAMESPACE = "gold_candidate_conformed_v4"
CALENDARS = {"dim_date"}
OMITTED = {"dim_source_place", "dim_video"}
PLACE_FACTS = {
    "fact_place_observation",
    "fact_review_corpus_snapshot",
    "fact_review_aspect_snapshot",
}
VIDEO_FACTS = {"fact_video_observation", "fact_comment_occurrence"}
VIDEO_BRIDGE = "bridge_video_keyword"
PLACE_FIELDS = {
    "source_place_key": "source_place_key",
    "identity_basis": "place_identity_basis",
    "place_name_raw": "place_name_raw",
    "place_type_raw": "place_type_raw",
    "address_raw": "address_raw",
    "district_raw": "district_raw",
    "province_raw": "province_raw",
    "latitude": "place_latitude",
    "longitude": "place_longitude",
    "source_url": "place_source_url",
}
VIDEO_FIELDS = {
    "platform": "platform",
    "source_video_id": "source_video_id",
    "description_raw": "video_description_raw",
    "author_raw": "video_author_raw",
    "hashtags": "video_hashtags",
    "content_url": "video_content_url",
    "posted_at_utc": "video_posted_at_utc",
    "posted_date_raw": "video_posted_date_raw",
    "posted_time_status": "video_posted_time_status",
}
VIDEO_IDENTITY = ("source_sk", "platform", "source_video_id")
PLACE_IDENTITY = ("source_sk", "source_place_key")

_parent = {t.name: t for t in PARENT_TABLES}


def slim_contract(table):
    fields = definitions(table)
    if table.name in PLACE_FACTS:
        fields.pop("source_place_sk")
        context = definitions(_parent["dim_source_place"])
        for original, target in PLACE_FIELDS.items():
            fields[target] = context[original].replace(original, target, 1)
    if table.name in VIDEO_FACTS | {VIDEO_BRIDGE}:
        fields.pop("video_sk")
        context = definitions(_parent["dim_video"])
        for original, target in VIDEO_FIELDS.items():
            if table.name in VIDEO_FACTS or original in {"platform", "source_video_id"}:
                fields[target] = context[original].replace(original, target, 1)
    grain = table.grain
    if table.name in PLACE_FACTS:
        grain = grain.replace("source_place_sk", "source_place_key")
    if table.name in VIDEO_FACTS | {VIDEO_BRIDGE}:
        grain = grain.replace("video_sk", "native video identity")
    return GoldTable(table.name, grain, ", ".join(fields.values()), table.partition_sql)


TABLES = tuple(slim_contract(t) for t in PARENT_TABLES if t.name not in OMITTED)
KEYS = {name: key for name, key in PARENT_KEYS.items() if name not in OMITTED}
REFERENCES = tuple(
    r for r in PARENT_REFERENCES if r[0] not in OMITTED and r[2] not in OMITTED
)
BUSINESS_GRAINS = {}
for _name, _grain in PARENT_GRAINS.items():
    if _name in PLACE_FACTS:
        _grain = tuple(
            "source_place_key" if key == "source_place_sk" else key for key in _grain
        )
        if "source_sk" not in _grain:
            _grain = ("source_sk", *_grain)
    elif _name == "fact_video_observation":
        _grain = (*VIDEO_IDENTITY, "source_observation_id")
    BUSINESS_GRAINS[_name] = _grain

INLINE_REFERENCE_NAMES = (
    "bridge_video_keyword.native_video_identity",
    "fact_comment_occurrence.native_video_identity",
    "fact_review_corpus_snapshot.source_place_identity",
    "fact_review_aspect_snapshot.source_place_corpus",
)
