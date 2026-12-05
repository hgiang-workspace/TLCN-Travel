"""Loss-checked V3 to V4 projection; no dimension loss is treated as data loss."""

from datetime import datetime

from travel_intelligence.gold.conformed_compact import validate_compact
from travel_intelligence.gold.conformed_m1 import fingerprint
from travel_intelligence.gold.conformed_services import rows_fingerprint, unique
from travel_intelligence.gold.conformed_slim_contracts import (
    BUSINESS_GRAINS,
    CALENDARS,
    KEYS,
    OMITTED,
    PLACE_FACTS,
    PLACE_FIELDS,
    PLACE_IDENTITY,
    REFERENCES,
    TABLES,
    VERSION,
    VIDEO_BRIDGE,
    VIDEO_FACTS,
    VIDEO_FIELDS,
    VIDEO_IDENTITY,
    definitions,
)

CHANGED_METADATA = {
    "release_id",
    "gold_run_id",
    "contract_version",
    "config_fingerprint",
    "built_at",
}


def key(row, columns):
    return tuple(row[c] for c in columns)


def consistent_context(rows, identity, attributes, label):
    context = {}
    for row in rows:
        identity_key = key(row, identity)
        if any(v is None or v == "" for v in identity_key):
            raise ValueError(f"Missing inline identity: {label}")
        content = fingerprint({field: row[field] for field in attributes})
        if identity_key in context and context[identity_key] != content:
            raise ValueError(f"Conflicting inline context: {label}")
        context[identity_key] = content
    return set(context)


def validate_slim(tables, release):
    if set(tables) != set(KEYS):
        raise ValueError("Unexpected V4 table set")
    contracts = {t.name: definitions(t) for t in TABLES}
    for name, rows in tables.items():
        unique(rows, KEYS[name], name)
        for row in rows:
            if set(row) != set(contracts[name]):
                raise ValueError(f"V4 fields differ: {name}")
            if name not in CALENDARS and (
                row["release_id"] != release or row["contract_version"] != VERSION
            ):
                raise ValueError("Mixed V4 release/version")
            if any(
                row[field] is None
                for field, definition in contracts[name].items()
                if "NOT NULL" in definition
            ):
                raise ValueError(f"Missing required V4 value: {name}")
    for child, local, parent, remote in REFERENCES:
        targets = {row[remote] for row in tables[parent]}
        if any(
            row[local] is not None and row[local] not in targets
            for row in tables[child]
        ):
            raise ValueError(f"Orphan V4 FK: {child}.{local}")
    for name, grain in BUSINESS_GRAINS.items():
        unique(tables[name], grain, name + " business grain")
    unique(
        tables[VIDEO_BRIDGE], (*VIDEO_IDENTITY, "source_keyword_id"), "video membership"
    )
    places = [row for name in PLACE_FACTS for row in tables[name]]
    consistent_context(
        places, PLACE_IDENTITY, tuple(PLACE_FIELDS.values()), "source place"
    )
    videos = [row for name in VIDEO_FACTS for row in tables[name]]
    consistent_context(videos, VIDEO_IDENTITY, tuple(VIDEO_FIELDS.values()), "video")
    observed_videos = {
        key(row, VIDEO_IDENTITY) for row in tables["fact_video_observation"]
    }
    for name in (VIDEO_BRIDGE, "fact_comment_occurrence"):
        if any(key(row, VIDEO_IDENTITY) not in observed_videos for row in tables[name]):
            raise ValueError(f"Unknown native video identity: {name}")
    observed_places = {
        key(row, PLACE_IDENTITY) for row in tables["fact_place_observation"]
    }
    if any(
        key(row, PLACE_IDENTITY) not in observed_places
        for row in tables["fact_review_corpus_snapshot"]
    ):
        raise ValueError("Review corpus has no source-place observation")
    corpus = {
        key(row, (*PLACE_IDENTITY, "corpus_id"))
        for row in tables["fact_review_corpus_snapshot"]
    }
    if any(
        key(row, (*PLACE_IDENTITY, "corpus_id")) not in corpus
        for row in tables["fact_review_aspect_snapshot"]
    ):
        raise ValueError("Aspect does not belong to a known source-place corpus")


def project_slim(
    parent, *, parent_release, release, run_id, built_at: datetime, config_fingerprint
):
    validate_compact(parent, parent_release)
    places = {row["source_place_sk"]: row for row in parent["dim_source_place"]}
    videos = {row["video_sk"]: row for row in parent["dim_video"]}
    used_places, used_videos = set(), set()
    result = {}
    for name in KEYS:
        rows = []
        for original in parent[name]:
            row = dict(original)
            if name in PLACE_FACTS:
                old_key = row.pop("source_place_sk")
                context = places[old_key]
                used_places.add(old_key)
                if original["source_sk"] != context["source_sk"]:
                    raise ValueError("Place source does not match its dimension")
                row.update(
                    {target: context[source] for source, target in PLACE_FIELDS.items()}
                )
            if name in VIDEO_FACTS | {VIDEO_BRIDGE}:
                old_key = row.pop("video_sk")
                context = videos[old_key]
                used_videos.add(old_key)
                if original["source_sk"] != context["source_sk"]:
                    raise ValueError("Video source does not match its dimension")
                row.update(
                    {
                        target: context[source]
                        for source, target in VIDEO_FIELDS.items()
                        if name in VIDEO_FACTS
                        or source in {"platform", "source_video_id"}
                    }
                )
            if name not in CALENDARS:
                row.update(
                    release_id=release,
                    contract_version=VERSION,
                    gold_run_id=run_id,
                    built_at=built_at,
                    config_fingerprint=config_fingerprint,
                )
            # Retain every original measure, quality flag, source identifier and NULL.
            removed = ({"source_place_sk"} if name in PLACE_FACTS else set()) | (
                {"video_sk"} if name in VIDEO_FACTS | {VIDEO_BRIDGE} else set()
            )
            for field in (
                set(original)
                - removed
                - (CHANGED_METADATA if name not in CALENDARS else set())
            ):
                if row[field] != original[field]:
                    raise ValueError(f"V4 changed retained value: {name}.{field}")
            rows.append(row)
        result[name] = rows
    if used_places != set(places) or used_videos != set(videos):
        raise ValueError("Omitted dimension has unrepresented members")
    validate_slim(result, release)
    return result, {
        "release_id": release,
        "model_version": VERSION,
        "table_counts": {name: len(rows) for name, rows in result.items()},
        "table_content_fingerprints": {
            name: rows_fingerprint(rows) for name, rows in result.items()
        },
        "inline_projection": {
            "omitted_tables": sorted(OMITTED),
            "source_place_count": len(places),
            "native_video_count": len(videos),
            "retained_values_changed": False,
            "retained_row_counts_unchanged": all(
                len(rows) == len(parent[name]) for name, rows in result.items()
            ),
            "nulls_preserved": True,
            "physical_fk_count": len(REFERENCES),
            "native_reference_checks": 4,
            "old_place_and_video_sk_removed": True,
            "surrogate_policy": "retained_row_ids_scoped_by_new_release_id",
        },
    }
