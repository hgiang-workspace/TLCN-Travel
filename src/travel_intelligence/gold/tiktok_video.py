"""Deterministic video-level Gold projection of the reviewed TikTok release."""

from collections import Counter
from datetime import datetime, timezone
from typing import Any

VIDEO_SOURCE = "travel.silver_v2.tiktok_video_reviewed"
COMMENT_SOURCE = "travel.silver_v2.tiktok_comment_reviewed"
FACT_TABLE = "travel.gold_v2.fact_social_video_reviewed"
BRIDGE_TABLE = "travel.gold_v2.bridge_social_video_keyword_reviewed"
FACT_SCHEMA = """
platform STRING, source_video_id STRING, video_sk STRING,
description STRING, source_url STRING, relevance_status STRING,
review_basis STRING, review_note STRING, source_video_verified BOOLEAN,
observation_id STRING, observed_at_utc TIMESTAMP, observed_at_raw STRING,
like_count BIGINT, comment_count_reported BIGINT, share_count BIGINT,
view_count BIGINT, total_engagement BIGINT,
bronze_source_record_id STRING, bronze_batch_id STRING,
gold_build_id STRING, silver_build_id STRING, silver_video_snapshot BIGINT
"""
BRIDGE_SCHEMA = """
platform STRING, source_video_id STRING, video_sk STRING,
keyword_id STRING, keyword STRING, target_province_raw STRING,
province_role STRING, gold_build_id STRING, silver_build_id STRING,
silver_video_snapshot BIGINT
"""


def _utc(value: datetime) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError("Observation must have a valid timestamp")
    # Spark session is explicitly UTC; its timestamp values arrive naive.
    return (
        value.replace(tzinfo=timezone.utc)
        if value.tzinfo is None
        else value.astimezone(timezone.utc)
    )


def project_videos(
    videos: list[dict[str, Any]],
    build_id: str,
    *,
    silver_build: str,
    silver_snapshot: int,
):
    facts, links = [], []
    identities, observation_ids = set(), set()
    for video in videos:
        identity = (video["platform"], video["source_video_id"])
        if not all(identity) or identity in identities:
            raise ValueError("Missing/duplicate video identity")
        identities.add(identity)
        if video["silver_build_id"] != silver_build:
            raise ValueError("Unexpected Silver build")
        if video["relevance_status"] not in {
            "relevant",
            "uncertain",
            "irrelevant",
            "unreviewed",
        }:
            raise ValueError("Invalid relevance status")
        if video["source_video_verified"] is not False:
            raise ValueError("Unexpected video verification scope")
        observations = video["observations"]
        if not observations:
            raise ValueError("Missing observations")
        for obs in observations:
            if not obs["observation_id"] or obs["observation_id"] in observation_ids:
                raise ValueError("Missing/duplicate observation identity")
            observation_ids.add(obs["observation_id"])
            _utc(obs["observed_at_utc"])
            for name in (
                "like_count",
                "reported_comment_count",
                "share_count",
                "view_count",
            ):
                value = obs[name]
                if value is not None and (type(value) is not int or value < 0):
                    raise ValueError("Invalid observation counter")
        latest = max(
            observations,
            key=lambda o: (_utc(o["observed_at_utc"]), o["observation_id"]),
        )
        parts = [
            latest[k] for k in ("like_count", "reported_comment_count", "share_count")
        ]
        facts.append(
            {
                "platform": identity[0],
                "source_video_id": identity[1],
                "video_sk": video["video_sk"],
                "description": video["description"],
                "source_url": video["content_url"],
                "relevance_status": video["relevance_status"],
                "review_basis": video["review_basis"],
                "review_note": video["review_note"],
                "source_video_verified": False,
                "observation_id": latest["observation_id"],
                "observed_at_utc": _utc(latest["observed_at_utc"]).replace(tzinfo=None),
                "observed_at_raw": latest["observed_at_raw"],
                "like_count": parts[0],
                "comment_count_reported": parts[1],
                "share_count": parts[2],
                "view_count": latest["view_count"],
                "total_engagement": sum(parts)
                if all(p is not None for p in parts)
                else None,
                "bronze_source_record_id": video["bronze_source_record_id"],
                "bronze_batch_id": video["bronze_batch_id"],
                "gold_build_id": build_id,
                "silver_build_id": silver_build,
                "silver_video_snapshot": silver_snapshot,
            }
        )
        keyword_ids = set()
        for mapping in video["keyword_mappings"]:
            if not mapping["keyword_id"] or mapping["keyword_id"] in keyword_ids:
                raise ValueError("Missing/duplicate keyword identity")
            keyword_ids.add(mapping["keyword_id"])
            if not mapping["keyword_raw"] or not mapping["keyword_raw"].strip():
                raise ValueError("Missing keyword")
            if mapping["province_role"] != "search_target_not_verified_video_location":
                raise ValueError("Unexpected geography scope")
            links.append(
                {
                    "platform": identity[0],
                    "source_video_id": identity[1],
                    "video_sk": video["video_sk"],
                    "keyword_id": mapping["keyword_id"],
                    "keyword": mapping["keyword_raw"],
                    "target_province_raw": mapping["target_province_raw"],
                    "province_role": mapping["province_role"],
                    "gold_build_id": build_id,
                    "silver_build_id": silver_build,
                    "silver_video_snapshot": silver_snapshot,
                }
            )
    if len({f["video_sk"] for f in facts}) != len(facts):
        raise ValueError("Duplicate video_sk")
    facts.sort(key=lambda f: (f["platform"], f["source_video_id"]))
    links.sort(key=lambda f: (f["platform"], f["source_video_id"], f["keyword_id"]))
    return facts, links, dict(Counter(f["relevance_status"] for f in facts))
