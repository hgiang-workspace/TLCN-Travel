"""Loss-checked business model: event context is a dimension, Facts keep grains."""

from travel_intelligence.gold.conformed_compact_contracts import (
    BUSINESS_GRAINS,
    CALENDARS,
    COMMENTS,
    EVENT,
    EVENT_CONTEXT_FIELDS,
    KEYS,
    NAMESPACE,
    OMITTED,
    POINT_FIELDS,
    REFERENCES,
    REQUEST_FIELDS,
    TABLES,
    TRENDS,
    VERSION,
    WEATHER,
    definitions,
)
from travel_intelligence.gold.conformed_lean import validate_lean
from travel_intelligence.gold.conformed_m1 import fingerprint
from travel_intelligence.gold.conformed_services import rows_fingerprint, unique


def validate_compact(tables, release):
    if set(tables) != set(KEYS):
        raise ValueError("Unexpected compact table set")
    contracts = {t.name: set(definitions(t)) for t in TABLES}
    for name, rows in tables.items():
        unique(rows, KEYS[name], name)
        if any(set(row) != contracts[name] for row in rows):
            raise ValueError(f"Compact fields differ: {name}")
        if name not in CALENDARS and any(
            row["release_id"] != release or row["contract_version"] != VERSION
            for row in rows
        ):
            raise ValueError("Mixed compact release/version")
    for child, local, parent, remote in REFERENCES:
        targets = {row[remote] for row in tables[parent]}
        if any(
            row[local] is not None and row[local] not in targets
            for row in tables[child]
        ):
            raise ValueError(f"Orphan compact FK: {child}.{local}")
    dates = {r["date_sk"]: r["calendar_date"] for r in tables["dim_date"]}
    for name, grain in BUSINESS_GRAINS.items():
        unique(tables[name], grain, name + " business grain")
    unique(tables[EVENT], ("source_sk", "source_occurrence_id"), "event occurrence")
    for row in tables[EVENT]:
        if (
            row["start_date_sk"] is None
            or row["end_date_sk"] is None
            or dates[row["end_date_sk"]] < dates[row["start_date_sk"]]
            or not row["date_precision_status"]
            or (row["venue_geography_sk"] is None)
            != (row["geography_mapping_status"] == "unresolved")
        ):
            raise ValueError("Invalid event context interval")
    for name in (TRENDS, WEATHER):
        for row in tables[name]:
            if dates[row["period_start_date_sk"]].day != 1:
                raise ValueError("Compact monthly period must reference day 1")
    for row in tables[TRENDS]:
        period = dates[row["period_start_date_sk"]]
        if (
            not row["normalization_group"]
            or row["normalization_scope"] != "single_keyword_full_requested_window"
            or not row["request_start"] <= period <= row["request_end"]
            or type(row["interest_score"]) is not int
            or not 0 <= row["interest_score"] <= 100
        ):
            raise ValueError("Invalid inline Trends context")
    for row in tables[WEATHER]:
        if (
            not row["source_point_id"]
            or not -90 <= row["requested_latitude"] <= 90
            or not -180 <= row["requested_longitude"] <= 180
            or not row["source_timezone"]
            or row["month_complete"] is not True
            or any(
                row[k] != row["expected_days"]
                for k in (
                    "available_days",
                    "valid_temperature_days",
                    "valid_rain_days",
                )
            )
        ):
            raise ValueError("Invalid inline weather context")
    video_sources = {r["video_sk"]: r["source_sk"] for r in tables["dim_video"]}
    for row in tables[COMMENTS]:
        if (
            row["source_sk"] != video_sources[row["video_sk"]]
            or type(row["comment_count"]) is not int
            or row["comment_count"] != 1
            or not isinstance(row["comment_text"], str)
            or not row["comment_text"].strip()
            or row["posted_time_status"] != "not_available_in_source"
        ):
            raise ValueError("Invalid comment occurrence or invented posted time")


def project_comments(tables, comments, video_rows, release):
    source_videos = {r["video_sk"]: r for r in video_rows}
    unique(video_rows, ("video_sk",), "comment source videos")
    unique(comments, ("comment_sk",), "comment source occurrences")
    targets = {(r["platform"], r["source_video_id"]): r for r in tables["dim_video"]}
    unique(
        tables["dim_video"], ("platform", "source_video_id"), "native video identity"
    )
    lineage = (
        "release_id",
        "gold_run_id",
        "config_fingerprint",
        "source_release_id",
        "built_at",
    )
    rows = []
    for comment in comments:
        video = source_videos.get(comment["video_sk"])
        if video is None or (comment["platform"], comment["source_video_id"]) != (
            video["platform"],
            video["source_video_id"],
        ):
            raise ValueError("Comment does not match its pinned source video")
        target = targets.get((video["platform"], video["source_video_id"]))
        if target is None:
            raise ValueError("Comment video has no governed dimension member")
        observed = {o["observation_id"] for o in video["observations"]}
        if not comment["evidence_observation_ids"] or not set(
            comment["evidence_observation_ids"]
        ).issubset(observed):
            raise ValueError("Comment evidence references another video observation")
        if not comment["comment_key"] or not comment["dedup_basis"]:
            raise ValueError("Comment identity/deduplication basis is missing")
        rows.append(
            {
                **{key: target[key] for key in lineage},
                "contract_version": VERSION,
                "comment_occurrence_sk": fingerprint(
                    ["comment_occurrence", release, comment["comment_sk"]]
                ),
                "source_sk": target["source_sk"],
                "video_sk": target["video_sk"],
                "source_comment_sk": comment["comment_sk"],
                "source_comment_key": comment["comment_key"],
                "source_comment_id_raw": comment["source_comment_id_raw"],
                "comment_text": comment["comment_text"],
                "author_raw": comment["author_raw"],
                "dedup_basis": comment["dedup_basis"],
                "comment_count": 1,
                "posted_time_status": "not_available_in_source",
                "evidence_observation_ids": comment["evidence_observation_ids"],
                "source_video_sk": comment["video_sk"],
                **{
                    key: comment[key]
                    for key in (
                        "bronze_source_record_id",
                        "bronze_source_row_index",
                        "bronze_batch_id",
                        "bronze_manifest_key",
                        "bronze_manifest_sha256",
                        "bronze_parquet_key",
                        "bronze_parquet_sha256",
                    )
                },
            }
        )
    return rows


def project_compact(lean, *, release, comments=(), video_rows=()):
    validate_lean(lean, release)
    points = {row["weather_point_sk"]: row for row in lean["dim_weather_point"]}
    requests = {row["request_sk"]: row for row in lean["dim_trends_request"]}
    # Dropping a dimension must not discard any unrepresented members.
    if set(points) != {row["weather_point_sk"] for row in lean[WEATHER]}:
        raise ValueError("Weather dimension has members not represented in Facts")
    if set(requests) != {row["request_sk"] for row in lean[TRENDS]}:
        raise ValueError("Trends dimension has members not represented in Facts")
    result = {}
    for name in KEYS:
        if name in {EVENT, COMMENTS}:
            continue
        rows = []
        for original in lean[name]:
            row = dict(original)
            if name == WEATHER:
                point = points[row.pop("weather_point_sk")]
                for key in (
                    "release_id",
                    "source_sk",
                    "geography_sk",
                    "geography_mapping_status",
                ):
                    if original[key] != point[key]:
                        raise ValueError(f"Weather point/Fact context differs: {key}")
                row.update({key: point[key] for key in POINT_FIELDS})
            elif name == TRENDS:
                request = requests[row.pop("request_sk")]
                for key in ("release_id", "keyword_sk"):
                    if original[key] != request[key]:
                        raise ValueError(f"Trends request/Fact context differs: {key}")
                row.update({key: request[key] for key in REQUEST_FIELDS})
            if name not in CALENDARS:
                row["contract_version"] = VERSION
            rows.append(row)
        result[name] = rows
    identities = {row["event_sk"]: row for row in lean[EVENT]}
    represented = set()
    events = []
    for occurrence in lean["fact_event_occurrence"]:
        identity = identities[occurrence["event_sk"]]
        represented.add(occurrence["event_sk"])
        if any(
            identity[k] != occurrence[k]
            for k in set(identity) & set(occurrence) - {"event_sk"}
        ):
            raise ValueError("Event identity/occurrence shared context mismatch")
        if occurrence["event_count"] != 1:
            raise ValueError("Event has a non-constant measure; cannot fold into Dim")
        events.append(
            {
                **identity,
                "event_sk": occurrence["event_occurrence_sk"],
                **{key: occurrence[key] for key in EVENT_CONTEXT_FIELDS},
                "contract_version": VERSION,
            }
        )
    if represented != set(identities):
        raise ValueError("Event dimension has identities without occurrences")
    result[EVENT] = events
    result[COMMENTS] = project_comments(result, comments, video_rows, release)
    validate_compact(result, release)
    # Every retained field except the declared removed FKs/version must be exact.
    for name, rows in result.items():
        if name in {EVENT, COMMENTS}:
            continue
        removed = (
            {"request_sk"}
            if name == TRENDS
            else {"weather_point_sk"}
            if name == WEATHER
            else set()
        )
        for before, after in zip(lean[name], rows, strict=True):
            for key in set(before) - removed - {"contract_version"}:
                if before[key] != after[key]:
                    raise ValueError(
                        f"Compact projection changed retained value: {name}.{key}"
                    )
    return result, {
        "model_version": VERSION,
        "table_counts": {k: len(v) for k, v in result.items()},
        "table_content_fingerprints": {
            k: rows_fingerprint(v) for k, v in result.items()
        },
        "compact_projection": {
            "namespace": NAMESPACE,
            "omitted_tables": sorted(OMITTED),
            "point_attributes_inlined": list(POINT_FIELDS),
            "request_attributes_inlined": list(REQUEST_FIELDS),
            "event_context_in_dimension": True,
            "event_occurrences_preserved": len(events),
            "event_identity_count": len(identities),
            "event_measure_policy": "count_distinct_event_sk_not_sum_constant_one",
            "business_grains": {k: list(v) for k, v in BUSINESS_GRAINS.items()},
            "comment_occurrence_count": len(result[COMMENTS]),
            "comment_posted_times_inferred": False,
            "source_point_count": len(points),
            "normalization_group_count": len(requests),
            "retained_table_row_counts_unchanged": all(
                len(v) == len(lean[k])
                for k, v in result.items()
                if k not in {EVENT, COMMENTS}
            ),
            "retained_values_changed": False,
            "nulls_preserved": True,
            "v2_tables_modified": False,
        },
    }
