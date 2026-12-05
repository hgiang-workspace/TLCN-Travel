"""Preserve atomic observations and source search memberships; no relevance filter."""

from __future__ import annotations

import calendar
import unicodedata
from collections import Counter
from datetime import timedelta

from travel_intelligence.gold.conformed_contracts import CALENDARS
from travel_intelligence.gold.conformed_events import validate_events
from travel_intelligence.gold.conformed_events_contracts import KEYS as EVENT_KEYS
from travel_intelligence.gold.conformed_m1 import date_key, fingerprint, month_key, utc
from travel_intelligence.gold.conformed_services import META, rows_fingerprint, unique
from travel_intelligence.gold.conformed_social_contracts import (
    KEYS,
    REFERENCES,
    VERSION,
)
from travel_intelligence.silver.province import normalize_province

PROVINCE_ROLE = "search_target_not_verified_video_location"
INTERACTIONS = ("like_count", "reported_comment_count", "share_count")
COUNTERS = (*INTERACTIONS, "view_count")


def required_text(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Missing source identity or literal query")
    return value


def valid_counter(value):
    return value is None or type(value) is int and 0 <= value <= 2**63 - 1


def latest_observations(rows):
    """Select an entire observation per video, timestamp then source ID; never SUM."""
    latest = {}
    for row in rows:
        previous = latest.get(row["video_sk"])
        key = (row["observed_at_utc"], row["source_observation_id"])
        if previous is None or key > (
            previous["observed_at_utc"],
            previous["source_observation_id"],
        ):
            latest[row["video_sk"]] = row
    return latest


def extend_calendar(tables, observed_days):
    dates = {r["date_sk"]: r for r in tables["dim_date"]}
    months = {r["month_sk"]: r for r in tables["dim_month"]}
    meta = {k: tables["dim_date"][0][k] for k in ("contract_version", "built_at")}
    days = [r["calendar_date"] for r in dates.values()] + list(observed_days)
    if any(not 2020 <= d.year <= 2100 for d in days):
        raise ValueError("Unsupported source observation date")
    current, end = min(days), max(days)
    end = end.replace(day=calendar.monthrange(end.year, end.month)[1])
    while current <= end:
        dates[date_key(current)] = {
            "date_sk": date_key(current),
            "calendar_date": current,
            "calendar_year": current.year,
            "calendar_quarter": (current.month - 1) // 3 + 1,
            "calendar_month": current.month,
            "month_start": current.replace(day=1),
            **meta,
        }
        months[month_key(current)] = {
            "month_sk": month_key(current),
            "month_start": current.replace(day=1),
            "calendar_year": current.year,
            "calendar_quarter": (current.month - 1) // 3 + 1,
            "calendar_month": current.month,
            "expected_days": calendar.monthrange(current.year, current.month)[1],
            **meta,
        }
        current += timedelta(days=1)
    tables["dim_date"], tables["dim_month"] = (
        list(dates.values()),
        list(months.values()),
    )


def build_social(base, video_rows, *, build_inputs, province_rules):
    release = fingerprint(build_inputs)
    validate_events(base, release)
    tables = {k: [dict(r) for r in base.get(k, [])] for k in KEYS}
    meta = {
        **{k: tables["dim_source"][0][k] for k in META},
        "contract_version": VERSION,
    }
    if meta["release_id"] != release:
        raise ValueError("Videos and base must use the same NEW release")
    unique(video_rows, ("video_sk",), "Silver video keys")
    unique(video_rows, ("platform", "source_video_id"), "native video identity")

    def sk(kind, *parts):
        return fingerprint([kind, release, *parts])

    source = sk("source", "tiktok")
    if any(r["source_id"] == "tiktok" for r in tables["dim_source"]):
        raise ValueError("TikTok source already exists in base")
    tables["dim_source"].append(
        {
            "source_sk": source,
            "source_id": "tiktok",
            "source_name": "TikTok",
            "source_type": "external_platform",
            "is_eligible": True,
            "exclusion_reason": None,
            **meta,
        }
    )
    travel = {
        r["geo_name"]: r["geography_sk"]
        for r in tables["dim_geography"]
        if r["geo_level"] == "travel_area"
        and r["geography_basis"] == "product_travel_taxonomy"
    }
    keywords = {r["keyword_id"]: r for r in tables["dim_keyword"]}
    source_labels, aliases = {}, {}
    observed_days = set()
    reused_keywords, new_keywords = set(), set()
    missing_raw_posted = mapping_links = 0
    pin = build_inputs["silver_inputs"]["tiktok_video"]
    for video in video_rows:
        if video["silver_build_id"] != pin["build_id"] or video["platform"] != "tiktok":
            raise ValueError("Mixed TikTok source/build ownership")
        identity = (
            required_text(video["platform"]),
            required_text(video["source_video_id"]),
        )
        video_sk = sk("video", *identity)
        raw_posted = video["posted_date_raw"]
        missing_raw_posted += raw_posted is None or raw_posted == ""
        tables["dim_video"].append(
            {
                "video_sk": video_sk,
                "source_sk": source,
                "platform": identity[0],
                "source_video_id": identity[1],
                "description_raw": video["description"],
                "author_raw": video["author_raw"],
                "hashtags": video["hashtags"],
                "content_url": video["content_url"],
                "posted_at_utc": None,
                "posted_date_raw": raw_posted,
                "posted_time_status": "missing"
                if raw_posted is None or raw_posted == ""
                else "source_raw_not_parsed",
                **meta,
            }
        )
        row_index = video["bronze_source_row_index"]
        if type(row_index) is not int or row_index < 0:
            raise ValueError("Invalid Bronze reviewed-record row index")
        record = fingerprint(
            [
                "tiktok_reviewed_bronze_record",
                required_text(video["bronze_batch_id"]),
                row_index,
                required_text(video["bronze_source_record_id"]),
            ]
        )
        observations = video["observations"]
        if not observations:
            raise ValueError("Video is missing atomic observations")
        unique(observations, ("observation_id",), "video observation identity")
        observation_ids = set()
        for observation in observations:
            oid = required_text(observation["observation_id"])
            observation_ids.add(oid)
            if any(not valid_counter(observation[name]) for name in COUNTERS):
                raise ValueError("Invalid source counter; do not replace it with zero")
            if observation["observed_at_utc"] is None:
                raise ValueError(
                    "Missing observation time; do not use posted/crawl time"
                )
            stamp = utc(observation["observed_at_utc"])
            day = (stamp + timedelta(hours=7)).date()
            observed_days.add(day)
            tables["fact_video_observation"].append(
                {
                    "video_observation_sk": sk("video_observation", *identity, oid),
                    "source_sk": source,
                    "video_sk": video_sk,
                    "source_observation_id": oid,
                    "observed_date_sk": date_key(day),
                    "observed_at_utc": stamp,
                    "time_basis": "source_observation_utc_not_posted_time",
                    **{name: observation[name] for name in COUNTERS},
                    "counters_valid": all(
                        observation[name] is not None for name in INTERACTIONS
                    ),
                    "source_record_sk": record,
                    **meta,
                }
            )
        native_keyword_ids = set()
        for mapping in video["keyword_mappings"] or []:
            mapping_links += 1
            native = required_text(mapping["keyword_id"])
            literal = unicodedata.normalize(
                "NFC", required_text(mapping["keyword_raw"])
            )
            if native in native_keyword_ids:
                raise ValueError("Duplicate native keyword ID in one video")
            native_keyword_ids.add(native)
            if mapping["province_role"] != PROVINCE_ROLE:
                raise ValueError(
                    "Unexpected search-target role; no video location inference"
                )
            if any(
                oid not in observation_ids
                for oid in mapping["evidence_observation_ids"] or []
            ):
                raise ValueError("Keyword evidence does not belong to the same video")
            label = mapping["target_province_raw"]
            definition = (literal, label, mapping["province_role"])
            if native in source_labels and source_labels[native] != definition:
                raise ValueError("Conflicting labels for the same native keyword ID")
            source_labels[native] = definition
            kid = fingerprint(["literal_keyword", literal, "NFC-v1"])
            keyword_sk = sk("keyword", kid)
            if kid in keywords:
                prior = keywords[kid]
                if (
                    prior["keyword_text"],
                    prior["normalization_version"],
                    prior["keyword_kind"],
                    prior["keyword_sk"],
                ) != (literal, "NFC-v1", "literal_search_query", keyword_sk):
                    raise ValueError(
                        "Shared keyword definition conflicts with literal policy"
                    )
                if kid not in new_keywords:
                    reused_keywords.add(kid)
            else:
                new_keywords.add(kid)
                keywords[kid] = {
                    "keyword_sk": keyword_sk,
                    "keyword_id": kid,
                    "keyword_text": literal,
                    "keyword_kind": "literal_search_query",
                    "language_code": None,
                    "normalization_version": "NFC-v1",
                    **meta,
                }
            normalized = normalize_province(label, province_rules)
            geo = travel.get(normalized["province_canonical"])
            status = "source_label_reporting_only" if geo else "unresolved"
            tables["bridge_video_keyword"].append(
                {
                    "video_keyword_sk": sk("video_keyword", *identity, native),
                    "video_sk": video_sk,
                    "keyword_sk": keyword_sk,
                    "source_sk": source,
                    "source_keyword_id": native,
                    "search_target_geography_sk": geo,
                    "target_label_raw": label,
                    "geography_mapping_status": status,
                    "province_role": mapping["province_role"],
                    **meta,
                }
            )
            if label:
                alias_id = sk(
                    "tiktok_geo_alias", label, PROVINCE_ROLE, province_rules.version
                )
                aliases[alias_id] = {
                    "mapping_id": alias_id,
                    "source_sk": source,
                    "alias_namespace": "tiktok_search_target",
                    "source_label": label,
                    "source_geography_version": province_rules.version,
                    "role_code": PROVINCE_ROLE,
                    "geography_sk": geo,
                    "mapping_status": status,
                    "mapping_method": normalized["province_match_method"],
                    "mapping_version": VERSION,
                    "evidence_uri": "repo:configs/geography/province_aliases.yaml",
                    "evidence_hash": build_inputs["resource_sha256"][
                        "configs/geography/province_aliases.yaml"
                    ],
                    **meta,
                }
    tables["dim_keyword"] = list(keywords.values())
    tables["bridge_geography_alias"].extend(aliases.values())
    extend_calendar(tables, observed_days)
    for name in tables:
        tables[name].sort(key=lambda r: tuple(r[k] for k in KEYS[name]))
    validate_social(tables, release)
    latest = latest_observations(tables["fact_video_observation"])
    return tables, {
        "videos": {
            "source_rows": len(video_rows),
            "video_count": len(tables["dim_video"]),
            "observation_count": len(tables["fact_video_observation"]),
            "source_keyword_mapping_rows": mapping_links,
            "keyword_bridge_rows": len(tables["bridge_video_keyword"]),
            "distinct_source_keyword_ids": len(source_labels),
            "new_literal_keywords": len(new_keywords),
            "reused_base_keywords": len(reused_keywords),
            "latest_video_count": len(latest),
            "latest_complete_interaction_videos": sum(
                r["counters_valid"] for r in latest.values()
            ),
            "missing_raw_posted_dates": missing_raw_posted,
            "source_relevance_counts_diagnostic_only": dict(
                Counter(r["relevance_status"] for r in video_rows)
            ),
            "bridge_mapping_status_counts": dict(
                Counter(
                    r["geography_mapping_status"]
                    for r in tables["bridge_video_keyword"]
                )
            ),
            "relevance_filter_applied": False,
            "video_location_inferred": False,
            "comment_migration_performed": False,
        },
        "table_counts": {k: len(v) for k, v in tables.items()},
        "table_content_fingerprints": {
            k: rows_fingerprint(v) for k, v in tables.items()
        },
    }


def validate_social(tables, release):
    if set(tables) != set(KEYS):
        raise ValueError("Incomplete video candidate")
    validate_events({k: tables[k] for k in EVENT_KEYS}, release)
    for name, rows in tables.items():
        unique(rows, KEYS[name], name)
        if name not in CALENDARS and any(r["release_id"] != release for r in rows):
            raise ValueError("Mixed video candidate release")
    for child, local, parent, remote in REFERENCES:
        parent_keys = {r[remote] for r in tables[parent]}
        if any(
            r[local] is not None and r[local] not in parent_keys for r in tables[child]
        ):
            raise ValueError(f"Orphan FK: {child}.{local}")
    unique(tables["dim_keyword"], ("keyword_id",), "shared keyword identity")
    unique(tables["dim_video"], ("platform", "source_video_id"), "video identity")
    unique(
        tables["bridge_video_keyword"],
        ("video_sk", "source_keyword_id"),
        "video keyword grain",
    )
    unique(
        tables["fact_video_observation"],
        ("video_sk", "source_observation_id"),
        "video observation grain",
    )
    videos = {r["video_sk"]: r for r in tables["dim_video"]}
    provider = next(
        r["source_sk"] for r in tables["dim_source"] if r["source_id"] == "tiktok"
    )
    if any(
        r["source_sk"] != provider
        or r["platform"] != "tiktok"
        or r["posted_at_utc"] is not None
        for r in videos.values()
    ):
        raise ValueError("Invalid video source or inferred posted timestamp")
    for row in tables["fact_video_observation"]:
        complete = all(row[k] is not None for k in INTERACTIONS)
        if (
            row["source_sk"] != videos[row["video_sk"]]["source_sk"]
            or any(not valid_counter(row[k]) for k in COUNTERS)
            or row["counters_valid"] is not complete
            or row["observed_date_sk"]
            != date_key((utc(row["observed_at_utc"]) + timedelta(hours=7)).date())
        ):
            raise ValueError("Inconsistent observation source/counters/date")
    for row in tables["bridge_video_keyword"]:
        if (
            row["source_sk"] != videos[row["video_sk"]]["source_sk"]
            or row["province_role"] != PROVINCE_ROLE
            or (row["search_target_geography_sk"] is None)
            != (row["geography_mapping_status"] == "unresolved")
        ):
            raise ValueError("Inconsistent keyword source or search-target mapping")
