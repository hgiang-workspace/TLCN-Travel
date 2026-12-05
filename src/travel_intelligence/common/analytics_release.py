"""Immutable, validated snapshot pins shared by analytics serving and publication."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path

SCHEMA = "business-analytics-release-v1"
V2_RELEASE = "sha256:687933bdf7f8d4107344102651d39fb4daa0d06eab6fd214e9b8a170309d90b8"
V2_PINS = {
    "dim_date": "4470384429829967917",
    "dim_weather_point": "1953454324337491561",
    "dim_trends_request": "6792681730272416042",
    "dim_keyword": "9035585412880702515",
    "dim_geography": "3565110708913903198",
    "fact_weather_monthly": "1680182367385201186",
    "fact_search_interest_monthly": "6837824225246087883",
    "dim_event": "5209548777498940428",
    "fact_event_occurrence": "7872012869707404230",
}
V3_TABLES = set(V2_PINS) - {
    "dim_weather_point",
    "dim_trends_request",
    "fact_event_occurrence",
}
COUNTS = {
    "dim_date": 2557,
    "dim_source": 7,
    "dim_geography": 130,
    "dim_keyword": 356,
    "bridge_geography_alias": 308,
    "dim_source_place": 6855,
    "dim_aspect": 7,
    "dim_operator": 90,
    "dim_event": 58,
    "dim_video": 3089,
    "bridge_video_keyword": 3148,
    "fact_search_interest_monthly": 5248,
    "fact_weather_monthly": 5166,
    "fact_place_observation": 6855,
    "fact_review_corpus_snapshot": 4000,
    "fact_review_aspect_snapshot": 12176,
    "fact_transport_offer_snapshot": 338,
    "fact_video_observation": 3353,
    "fact_comment_occurrence": 13241,
}


@dataclass(frozen=True)
class AnalyticsRelease:
    release_id: str
    namespace: str
    pins: tuple[tuple[str, str], ...]

    @property
    def backend(self) -> str:
        return {
            "travel.gold_candidate_conformed_v2": "conformed_v2",
            "travel.gold_candidate_conformed_v3": "conformed_v3",
            "travel.gold_candidate_conformed_v5": "conformed_v5",
        }[self.namespace]

    def snapshots(self) -> dict[str, str]:
        return dict(self.pins)

    def metadata(self) -> dict:
        return {
            "gold_release_id": self.release_id,
            "gold_namespace": self.namespace,
            "gold_table_snapshots": self.snapshots(),
            "serving_backend": self.backend,
            "scope": "search_weather_events_business_analytics",
        }


def release_from_manifest(raw: dict) -> AnalyticsRelease:
    if not isinstance(raw, dict):
        raise ValueError("Analytics manifest must be an object")
    if raw.get("schema_version") != SCHEMA:
        raise ValueError("Unsupported analytics release manifest")
    namespace = raw.get("namespace")
    if namespace not in {
        "travel.gold_candidate_conformed_v2",
        "travel.gold_candidate_conformed_v3",
        "travel.gold_candidate_conformed_v5",
    }:
        raise ValueError("Unsupported analytics namespace")
    release = raw.get("release_id")
    if not isinstance(release, str) or not re.fullmatch(
        r"sha256:[0-9a-f]{64}", release
    ):
        raise ValueError("Invalid analytics release ID")
    pins = raw.get("snapshots", {})
    if not isinstance(pins, dict):
        raise ValueError("Analytics snapshots must be an object")
    required = set(V2_PINS) if namespace.endswith("_v2") else V3_TABLES
    if set(pins) != required:
        raise ValueError("Analytics snapshots must be a complete source group")
    for value in pins.values():
        if (
            not isinstance(value, str)
            or not re.fullmatch(r"[1-9][0-9]{0,18}", value)
            or int(value) > 9223372036854775807
        ):
            raise ValueError("Snapshot ID must be an exact positive int64 string")
    return AnalyticsRelease(release, namespace, tuple(sorted(pins.items())))


def known_v2_release() -> AnalyticsRelease:
    return release_from_manifest(
        {
            "schema_version": SCHEMA,
            "namespace": "travel.gold_candidate_conformed_v2",
            "release_id": V2_RELEASE,
            "snapshots": V2_PINS,
        }
    )


def load_release(path: str | Path) -> AnalyticsRelease:
    return release_from_manifest(json.loads(Path(path).read_text(encoding="utf-8-sig")))


def manifest_from_write(report: dict) -> dict:
    """Publication is called only after the owner script verifies Spark and Trino."""
    body = json.dumps(
        report["build_inputs"],
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    release = "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest()
    if (
        report.get("mode") != "WRITE"
        or report.get("namespace") != "travel.gold_candidate_conformed_v3"
        or report.get("release_id") != release
        or report.get("table_counts") != COUNTS
        or set(report.get("table_snapshots", {})) != set(COUNTS)
        or report.get("spark_schema_verified") is not True
        or report.get("logical_keys_verified") is not True
    ):
        raise ValueError("Expected verified compact v3 WRITE report")
    for name, pin in report["table_snapshots"].items():
        if (
            pin.get("table") != report["namespace"] + "." + name
            or pin.get("spark_snapshot_verified") is not True
            or pin.get("row_count") != COUNTS[name]
            or not isinstance(pin.get("snapshot_id"), str)
            or not re.fullmatch(r"[1-9][0-9]{0,18}", pin["snapshot_id"])
            or int(pin["snapshot_id"]) > 9223372036854775807
        ):
            raise ValueError("Invalid compact snapshot acknowledgement: " + name)
    raw = {
        "schema_version": SCHEMA,
        "namespace": report["namespace"],
        "release_id": release,
        "snapshots": {
            n: report["table_snapshots"][n]["snapshot_id"] for n in sorted(V3_TABLES)
        },
    }
    release_from_manifest(raw)
    return raw
