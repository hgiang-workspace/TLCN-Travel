"""Read-only pinned Events/TikTok inventory; no NLP, DDL or product writes."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

from scripts.gold.plan_conformed_m2 import (
    profile_issues,
    valid_build,
    valid_snapshot,
)
from travel_intelligence.gold.conformed_contracts import NAMESPACE
from travel_intelligence.gold.conformed_m1 import fingerprint
from travel_intelligence.gold.conformed_services_contracts import (
    TABLE_BY_NAME,
)
from travel_intelligence.gold.conformed_services_contracts import (
    VERSION as M2_VERSION,
)

VERSION = "gold-conformed-m3-inventory-v1"
KEYS = {
    "tourism_event": "event_sk",
    "tiktok_video": "video_sk",
    "tiktok_comment": "comment_sk",
}
RELATIONS = {
    "comment_video_count",
    "comments_without_usable_mapping",
    "mapped_event_count",
    "unresolved_event_count",
}
REQUIRED = {
    "tourism_event": {
        "event_sk",
        "silver_build_id",
        "source_event_id",
        "event_name",
        "province_raw",
        "geo_id",
        "mapping_status",
        "start_date",
        "end_date",
        "date_precision",
        "source",
        "source_url",
        "collected_at_utc",
        "quality_codes",
        "source_record_sk",
    },
    "tiktok_video": {
        "video_sk",
        "silver_build_id",
        "platform",
        "source_video_id",
        "content_url",
        "relevance_status",
        "source_video_verified",
        "keyword_mappings",
        "observations",
    },
    "tiktok_comment": {
        "comment_sk",
        "silver_build_id",
        "video_sk",
        "platform",
        "source_video_id",
        "comment_text",
        "dedup_basis",
        "evidence_observation_ids",
    },
}


def source_for(name):
    if name not in KEYS:
        raise ValueError("Table is outside the M3 inventory allowlist")
    return "tourism_events" if name == "tourism_event" else "tiktok"


def validate_manifest(value):
    if (
        value.get("version") != VERSION
        or set(value.get("source_builds", {})) != {"tourism_events", "tiktok"}
        or set(value.get("snapshots", {})) != set(KEYS)
        or set(value.get("baseline_rows", {})) != set(KEYS)
        or set(value.get("baseline_relations", {})) != RELATIONS
    ):
        raise ValueError("Incomplete/unsupported M3 manifest")
    if not all(valid_snapshot(v) for v in value["snapshots"].values()):
        raise ValueError("Snapshots must be exact positive 64-bit ID strings")
    if not all(valid_build(v) for v in value["source_builds"].values()):
        raise ValueError("Expected exact source Silver build IDs")
    if any(
        type(v) is not int or v < 0
        for bucket in ("baseline_rows", "baseline_relations")
        for v in value[bucket].values()
    ):
        raise ValueError("Expected nonnegative baseline counts")


def validate_m2_report(value):
    if (
        value.get("mode") != "WRITE"
        or value.get("namespace") != f"travel.{NAMESPACE}"
        or not valid_build(value.get("release_id"))
        or not isinstance(value.get("build_inputs"), dict)
        or value["build_inputs"].get("contract_version") != M2_VERSION
        or fingerprint(value["build_inputs"]) != value["release_id"]
        or set(value.get("table_snapshots", {})) != set(TABLE_BY_NAME)
        or set(value.get("table_counts", {})) != set(TABLE_BY_NAME)
    ):
        raise ValueError("Expected the complete acknowledged M2 WRITE report")
    for name, pin in value["table_snapshots"].items():
        if (
            pin.get("table") != f"travel.{NAMESPACE}.{name}"
            or not valid_snapshot(pin.get("snapshot_id"))
            or pin.get("spark_snapshot_verified") is not True
            or type(pin.get("row_count")) is not int
            or pin["row_count"] < 0
            or value["table_counts"][name] != pin["row_count"]
        ):
            raise ValueError(f"Invalid M2 table pin: {name}")
    # Saved acknowledgements do not manufacture live Trino or pytest evidence.


def label(value):
    return value.strip() if isinstance(value, str) else ""


def profile_rows(inputs, schemas, manifest):
    """Inspect source keys/relationships, without text extraction or new mappings."""
    profiles = {}
    for name, key in KEYS.items():
        rows = inputs[name]
        missing = REQUIRED[name] - {field["name"] for field in schemas[name]}
        keys = [row.get(key) for row in rows]
        issues = profile_issues(
            len(rows),
            len(set(keys)),
            sum(not label(k) for k in keys),
            manifest["baseline_rows"][name],
        )
        if missing:
            issues.append("MISSING_REQUIRED_FIELDS")
        if any(
            row.get("silver_build_id") != manifest["source_builds"][source_for(name)]
            for row in rows
        ):
            issues.append("WRONG_SILVER_BUILD_OWNERSHIP")
        profiles[name] = {
            "row_count": len(rows),
            "unique_keys": len(set(keys)),
            "null_key_rows": sum(not label(k) for k in keys),
            "schema": schemas[name],
            "missing_fields": sorted(missing),
            "issues": issues,
        }
    if any(p["issues"] for p in profiles.values()):
        return profiles, {}, {}

    events = inputs["tourism_event"]
    event_profile = profiles["tourism_event"]
    valid_dates = [
        row
        for row in events
        if type(row["start_date"]) is date
        and type(row["end_date"]) is date
        and row["end_date"] >= row["start_date"]
    ]
    event_profile.update(
        mapping_status_counts=dict(Counter(r["mapping_status"] for r in events)),
        date_precision_counts=dict(Counter(r["date_precision"] for r in events)),
        invalid_date_rows=len(events) - len(valid_dates),
        mapped_without_geo=sum(
            r["mapping_status"] == "mapped" and not label(r["geo_id"]) for r in events
        ),
        first_start_date=min((r["start_date"] for r in valid_dates), default=None),
        last_end_date=max((r["end_date"] for r in valid_dates), default=None),
    )
    for k in ("first_start_date", "last_end_date"):
        value = event_profile[k]
        event_profile[k] = value.isoformat() if value is not None else None
    if event_profile["invalid_date_rows"] or event_profile["mapped_without_geo"]:
        event_profile["issues"].append("INVALID_EVENT_DATES_OR_MAPPING")

    videos = {r["video_sk"]: r for r in inputs["tiktok_video"]}
    groups_for_video = {}
    keyword_labels = defaultdict(set)
    observation_keys = set()
    observations = 0
    missing_observation_time = duplicate_observations = invalid_counters = 0
    malformed_nested = missing_mapping_fields = 0
    for key, row in videos.items():
        groups = set()
        for mapping in row["keyword_mappings"] or []:
            required = {
                "keyword_id",
                "keyword_raw",
                "target_province_raw",
                "province_role",
            }
            if not isinstance(mapping, dict) or not required <= set(mapping):
                malformed_nested += 1
                continue
            group = tuple(
                label(mapping[k])
                for k in (
                    "target_province_raw",
                    "keyword_id",
                    "keyword_raw",
                )
            )
            if not all(group):
                missing_mapping_fields += 1
                continue
            groups.add(group)
            keyword_labels[group[1]].add((group[0], group[2]))
        groups_for_video[key] = groups
        for observation in row["observations"] or []:
            required = {
                "observation_id",
                "observed_at_utc",
                "like_count",
                "reported_comment_count",
                "share_count",
                "view_count",
            }
            if not isinstance(observation, dict) or not required <= set(observation):
                malformed_nested += 1
                continue
            observations += 1
            identity = (key, observation["observation_id"])
            duplicate_observations += identity in observation_keys
            if not label(observation["observation_id"]):
                malformed_nested += 1
            observation_keys.add(identity)
            missing_observation_time += observation["observed_at_utc"] is None
            invalid_counters += any(
                value is not None and (type(value) is not int or value < 0)
                for value in (
                    observation[k]
                    for k in (
                        "like_count",
                        "reported_comment_count",
                        "share_count",
                        "view_count",
                    )
                )
            )
    video_profile = profiles["tiktok_video"]
    video_profile.update(
        observation_count=observations,
        duplicate_observation_keys=duplicate_observations,
        observations_without_time=missing_observation_time,
        observations_with_invalid_counters=invalid_counters,
        malformed_nested_records=malformed_nested,
        incomplete_keyword_mappings=missing_mapping_fields,
        conflicting_keyword_ids=sum(len(v) > 1 for v in keyword_labels.values()),
        relevance_status_counts=dict(
            Counter(r["relevance_status"] for r in videos.values())
        ),
        source_video_verified_count=sum(
            r["source_video_verified"] is True for r in videos.values()
        ),
    )
    if (
        malformed_nested
        or duplicate_observations
        or video_profile["conflicting_keyword_ids"]
    ):
        video_profile["issues"].append("INVALID_VIDEO_OBSERVATION_OR_KEYWORD_IDENTITY")
    if invalid_counters:
        video_profile["issues"].append("INVALID_COUNTER_VALUES")

    comments = inputs["tiktok_comment"]
    orphan = identity_mismatch = empty = ungrouped = 0
    used_videos = set()
    keyword_groups = set()
    provinces = set()
    for row in comments:
        video = videos.get(row["video_sk"])
        empty += not label(row["comment_text"])
        if video is None:
            orphan += 1
            continue
        used_videos.add(row["video_sk"])
        identity_mismatch += (
            row["platform"] != video["platform"]
            or row["source_video_id"] != video["source_video_id"]
        )
        groups = groups_for_video[row["video_sk"]]
        ungrouped += not groups
        keyword_groups.update(groups)
        provinces.update(group[0] for group in groups)
    profiles["tiktok_comment"].update(
        orphan_video_rows=orphan,
        video_identity_mismatch_rows=identity_mismatch,
        empty_comment_rows=empty,
        dedup_basis_counts=dict(Counter(r["dedup_basis"] for r in comments)),
    )
    if orphan or identity_mismatch or empty:
        profiles["tiktok_comment"]["issues"].append(
            "INVALID_COMMENT_VIDEO_LINK_OR_TEXT"
        )
    relations = {
        "comment_video_count": len(used_videos),
        "comments_without_usable_mapping": ungrouped,
        "mapped_event_count": sum(r["mapping_status"] == "mapped" for r in events),
        "unresolved_event_count": sum(
            r["mapping_status"] == "unresolved" for r in events
        ),
    }
    issues = [
        f"BASELINE_DIFFERS:{k}"
        for k, v in relations.items()
        if v != manifest["baseline_relations"][k]
    ]
    return (
        profiles,
        relations,
        {
            "issues": issues,
            "keyword_groups_with_comments": len(keyword_groups),
            "province_groups_with_comments": len(provinces),
            "video_location_inferred": False,
            "term_extraction_performed": False,
        },
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--m2-report", default="artifacts/gold-conformed-m2-write.json")
    args = parser.parse_args(argv)
    root = Path(__file__).resolve().parents[2]
    manifest_path = root / "configs/gold/conformed_m3_inputs.json"
    manifest_bytes = manifest_path.read_bytes()
    manifest = json.loads(manifest_bytes.decode("utf-8-sig"))
    validate_manifest(manifest)
    report_path = (root / args.m2_report).resolve()
    report_path.relative_to((root / "artifacts").resolve())
    report_bytes = report_path.read_bytes()
    parent = json.loads(report_bytes.decode("utf-8-sig"))
    validate_m2_report(parent)
    if not hasattr(time, "tzset"):
        raise RuntimeError("Run this inventory inside the Linux Spark service")
    os.environ["TZ"] = "UTC"
    time.tzset()

    from pyspark.sql import functions as F

    from scripts.smoke.spark_iceberg_smoke import build_spark

    spark = build_spark()
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        inputs, schemas = {}, {}
        for name in KEYS:
            frame = spark.read.option("snapshot-id", manifest["snapshots"][name]).table(
                f"travel.silver_v2.{name}"
            )
            if "silver_build_id" not in frame.columns:
                raise ValueError(f"Missing Silver ownership column: {name}")
            schemas[name] = [
                {
                    "name": f.name,
                    "type": f.dataType.simpleString(),
                    "nullable": f.nullable,
                }
                for f in frame.schema
            ]
            inputs[name] = [
                r.asDict(recursive=True)
                for r in frame.where(
                    F.col("silver_build_id")
                    == manifest["source_builds"][source_for(name)]
                ).toLocalIterator()
            ]
        profiles, relations, details = profile_rows(inputs, schemas, manifest)
        for name in KEYS:
            profiles[name].update(
                table=f"travel.silver_v2.{name}",
                snapshot_id=manifest["snapshots"][name],
                silver_build_id=manifest["source_builds"][source_for(name)],
            )
        if (
            manifest_path.read_bytes() != manifest_bytes
            or report_path.read_bytes() != report_bytes
        ):
            raise ValueError("M3 manifest/M2 report changed during inventory")
        result = {
            "mode": "INVENTORY",
            "inventory_version": VERSION,
            "m2_release_id": parent["release_id"],
            "source_table_count": len(profiles),
            "ready_for_m3_builder": bool(relations)
            and not details.get("issues")
            and all(not p["issues"] for p in profiles.values()),
            "ready_for_write": False,
            "writes_performed": False,
            "product_cutover_performed": False,
            "profiles": profiles,
            "relations": relations,
            "details": details,
            "input_manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
            "m2_write_report_sha256": hashlib.sha256(report_bytes).hexdigest(),
            "scope_note": (
                "Pinned inventory only; no term extraction, new mappings or Gold build"
            ),
        }
        result["inventory_id"] = fingerprint(result)
        print(json.dumps(result, ensure_ascii=True, indent=2, allow_nan=False))
        if not result["ready_for_m3_builder"]:
            raise SystemExit(2)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
