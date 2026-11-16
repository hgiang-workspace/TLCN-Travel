"""Pure, dry-run-only preparation for a TripAdvisor Silver v2 candidate.

There is intentionally no catalog, SQL, Spark, or object-store writer here.
"""

from __future__ import annotations

import hashlib
import math
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

from travel_intelligence.sentiment.contracts import text_hash
from travel_intelligence.sentiment.reuse import (
    PREPROCESSING_PROVENANCE,
    TAXONOMY_PROVENANCE,
    AspectAggregationResult,
    GenerationSelection,
)
from travel_intelligence.sentiment.reuse_config import (
    canonical_json,
    sha256_fingerprint,
)
from travel_intelligence.silver.normalization import _id, source_record_id
from travel_intelligence.silver.tripadvisor_source import review_occurrence_id

SILVER_TABLES = (
    "source_record",
    "source_place",
    "source_record_place",
    "place_rating_observation",
    "place_rating_aspect_observation",
    "place_price_observation",
    "review",
    "review_sentiment",
    "review_aspect_sentiment",
    "data_quality_issue",
)


@dataclass(frozen=True)
class BronzeObjectPin:
    object_uri: str
    sha256: str


@dataclass(frozen=True)
class SnapshotPin:
    table: str
    snapshot_id: str


@dataclass(frozen=True)
class TripAdvisorBronzeRecord:
    batch_id: str
    source_row_index: int
    bronze_object_uri: str
    bronze_object_sha256: str
    payload_hash: str
    payload: Mapping[str, Any]
    ingested_at_utc: datetime
    source_record_id: str | None = None
    source_uri: str | None = None


@dataclass(frozen=True)
class PreparedSilverRows:
    tables: Mapping[str, tuple[Mapping[str, Any], ...]]


@dataclass(frozen=True)
class CandidateManifest:
    manifest_version: str
    build_id: str
    source_id: str
    bronze_objects: tuple[BronzeObjectPin, ...]
    enrichment_snapshots: tuple[SnapshotPin, ...]
    taxonomy_artifact_fingerprint: str
    taxonomy_mapping_fingerprint: str
    taxonomy_approval_record_fingerprint: str
    evidence_manifest_hash: str
    preprocessing_provenance: str
    table_payloads: Mapping[str, Mapping[str, Any]]
    manifest_hash: str


@dataclass(frozen=True)
class DryRunWritePlan:
    build_id: str
    namespace: str
    candidate_tables: tuple[str, ...]
    row_counts: Mapping[str, int]
    input_manifest_hash: str
    writes_authorized: bool = False


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("ingested_at_utc must be timezone-aware")
    return value.astimezone(timezone.utc)


def _jsonable(value: Any) -> Any:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("candidate timestamp must be UTC-aware")
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, Mapping):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [_jsonable(v) for v in value]
    return value


def table_payload_hash(rows: Iterable[Mapping[str, Any]], key: tuple[str, ...]) -> str:
    ordered = sorted(
        (_jsonable(dict(row)) for row in rows),
        key=lambda r: tuple(str(r[k]) for k in key),
    )
    return (
        "sha256:"
        + hashlib.sha256(
            b"".join(canonical_json(row) + b"\n" for row in ordered)
        ).hexdigest()
    )


def prepare_tripadvisor_rows(
    record: TripAdvisorBronzeRecord,
    selections: Mapping[int, GenerationSelection],
    aggregations: Mapping[int, AspectAggregationResult],
    *,
    build_id: str,
    taxonomy_version: str,
    taxonomy_mapping_fingerprint: str,
) -> PreparedSilverRows:
    """Transform one pinned Bronze occurrence; predictions are optional."""
    if not build_id or not record.batch_id or record.source_row_index < 0:
        raise ValueError("build and Bronze identity are required")
    ingested_at = _utc(record.ingested_at_utc)
    source_sk = source_record_id(
        "tripadvisor", record.batch_id, record.source_row_index
    )
    place_id = (
        _id("silver-place-v2", "tripadvisor", record.source_uri)
        if record.source_uri
        else None
    )
    source_record = {
        "source_record_sk": source_sk,
        "source_id": "tripadvisor",
        "batch_id": record.batch_id,
        "source_row_index": record.source_row_index,
        "bronze_object_uri": record.bronze_object_uri,
        "bronze_object_sha256": record.bronze_object_sha256,
        "payload_hash": record.payload_hash,
        "source_record_id": record.source_record_id,
        "source_uri": record.source_uri,
        "ingested_at_utc": ingested_at,
        "quality_status": "accepted",
        "silver_build_id": build_id,
    }
    payload = record.payload
    name = payload.get("entity_name", payload.get("name"))
    places: list[dict[str, Any]] = []
    if place_id and isinstance(name, str) and name:
        attrs = {
            "place_name": name,
            "place_type_raw": payload.get("entity_type"),
            "address_raw": payload.get("address"),
            "province_raw": payload.get("province"),
            "district_raw": payload.get("district"),
            "latitude": payload.get("lat"),
            "longitude": payload.get("lng"),
        }
        attribute_hash = sha256_fingerprint(attrs)
        places.append(
            {
                "source_place_version_sk": _id(
                    "silver-source-place-version-v2",
                    place_id,
                    ingested_at.isoformat(),
                    attribute_hash,
                ),
                "place_id": place_id,
                "source_id": "tripadvisor",
                **attrs,
                "resolved_geo_id": None,
                "geo_mapping_version": None,
                "geo_mapping_status": "unresolved",
                "effective_from_utc": ingested_at,
                "effective_to_utc": None,
                "is_current": True,
                "attribute_hash": attribute_hash,
                "first_seen_source_record_sk": source_sk,
                "silver_build_id": build_id,
            }
        )
    mappings = (
        {
            "source_record_place_sk": _id("silver-source-record-place-v2", source_sk),
            "source_record_sk": source_sk,
            "place_id": place_id,
            "mapping_version": "source-uri-v1",
            "mapping_status": "resolved" if place_id else "unresolved",
            "mapping_method": "validated_source_uri" if place_id else None,
            "confidence": None,
            "decided_at_utc": ingested_at,
            "silver_build_id": build_id,
        },
    )
    rating_id = _id("silver-place-rating-observation-v2", source_sk)
    ratings = (
        {
            "rating_observation_sk": rating_id,
            "source_record_sk": source_sk,
            "place_id": place_id,
            "observed_at_utc": None,
            "observed_at_raw": payload.get("scraped_at"),
            "rating": payload.get("rating", payload.get("rating_avg")),
            "rating_scale": None,
            "review_count": payload.get("review_count"),
            "quality_status": "unvalidated_scale",
            "silver_build_id": build_id,
        },
    )
    aspect_ratings = []
    for ordinal, aspect in enumerate(
        ("quality", "price", "service", "location", "space")
    ):
        value = payload.get(f"rating_{aspect}")
        if value is not None:
            aspect_ratings.append(
                {
                    "rating_aspect_observation_sk": _id(
                        "silver-rating-aspect-v2", rating_id, aspect
                    ),
                    "rating_observation_sk": rating_id,
                    "aspect_code_raw": aspect,
                    "aspect_ordinal": ordinal,
                    "rating": value,
                    "rating_scale": None,
                    "quality_status": "unvalidated_scale",
                    "silver_build_id": build_id,
                }
            )
    prices = []
    if payload.get("price_min") is not None or payload.get("price_max") is not None:
        prices.append(
            {
                "price_observation_sk": _id("silver-price-observation-v2", source_sk),
                "source_record_sk": source_sk,
                "place_id": place_id,
                "price_min": payload.get("price_min"),
                "price_max": payload.get("price_max"),
                "currency": payload.get("currency"),
                "price_unit_raw": None,
                "quality_status": "unvalidated",
                "silver_build_id": build_id,
            }
        )
    reviews: list[dict[str, Any]] = []
    sentiments: list[dict[str, Any]] = []
    aspects: list[dict[str, Any]] = []
    raw_reviews = payload.get("reviews") or []

    for ordinal, raw in enumerate(raw_reviews):
        if not isinstance(raw, Mapping):
            raise ValueError("Bronze review must be an object")

        raw_text = raw.get("detail_review")
        if not isinstance(raw_text, str) or not raw_text.strip():
            raise ValueError("Bronze review text is missing")

        review_sk = review_occurrence_id(source_sk, ordinal)
        selection = selections.get(ordinal)
        selected = selection.selected if selection is not None else None

        # Validate enrichment only when an eligible prediction exists.
        if selected is not None:
            if (
                selection.review.identity.review_id != review_sk
                or selected.review_id != review_sk
            ):
                raise ValueError(
                    "enrichment review identity does not match Bronze occurrence"
                )
            if text_hash(raw_text) != selected.review_text_hash:
                raise ValueError(
                    "enrichment text hash does not match Bronze occurrence"
                )

        # Bronze review exists independently of enrichment.
        reviews.append(
            {
                "review_sk": review_sk,
                "source_record_sk": source_sk,
                "review_ordinal": ordinal,
                "raw_review_id": (
                    str(raw.get("index")) if raw.get("index") is not None else None
                ),
                "logical_review_id": None,
                "place_id": place_id,
                "review_title": raw.get("key_review"),
                "review_text": raw_text,
                "review_rating": raw.get("rating"),
                "rating_scale": None,
                "language_code": raw.get("language"),
                "review_created_at_utc": None,
                "event_at_utc": None,
                "quality_status": (
                    "enrichment_reused" if selected is not None else "accepted"
                ),
                "dedup_status": "not_deduplicated",
                "enrichment_generation_id": (
                    selected.processing_run_id if selected is not None else None
                ),
                "silver_build_id": build_id,
            }
        )

        if selected is None:
            continue

        # Enrichment outputs require a validated selection.
        sentiments.append(
            {
                "review_sk": review_sk,
                "enrichment_generation_id": selected.processing_run_id,
                "legacy_review_sentiment_id": selected.review_sentiment_id,
                "sentiment_label": selected.sentiment_label,
                "confidence": selected.confidence,
                "input_text_hash": selected.review_text_hash,
                "model_id": selected.model_id,
                "model_fingerprint": selected.model_fingerprint,
                "config_fingerprint": selected.config_fingerprint,
                "processing_run_id": selected.processing_run_id,
                "preprocessing_provenance": PREPROCESSING_PROVENANCE,
                "silver_build_id": build_id,
            }
        )

        aggregate = aggregations.get(ordinal)
        if aggregate is None:
            continue

        for item in aggregate.aggregates:
            if (
                item.review_id != review_sk
                or item.review_sentiment_id != selected.review_sentiment_id
            ):
                raise ValueError("aspect aggregate parent does not match selection")

            confidence = item.winning_segment.confidence
            if confidence is None or not math.isfinite(confidence):
                raise ValueError("invalid aggregate winner confidence")

            aspects.append(
                {
                    "review_sk": review_sk,
                    "enrichment_generation_id": selected.processing_run_id,
                    "aspect_code": item.mapped_aspect,
                    "legacy_aspect_sentiment_id": (
                        item.winning_segment.aspect_sentiment_id
                    ),
                    "sentiment_label": item.winning_segment.sentiment_label,
                    "confidence": confidence,
                    "mention_count": item.mention_count,
                    "aggregation_method": (
                        "max_confidence_then_segment_hash_ordinal_id"
                    ),
                    "input_text_hash": selected.review_text_hash,
                    "taxonomy_version": taxonomy_version,
                    "taxonomy_mapping_fingerprint": taxonomy_mapping_fingerprint,
                    "taxonomy_provenance": TAXONOMY_PROVENANCE,
                    "silver_build_id": build_id,
                }
            )

    tables: dict[str, tuple[Mapping[str, Any], ...]] = {
        name: () for name in SILVER_TABLES
    }
    tables.update(
        {
            "source_record": (source_record,),
            "source_place": tuple(places),
            "source_record_place": mappings,
            "place_rating_observation": ratings,
            "place_rating_aspect_observation": tuple(aspect_ratings),
            "place_price_observation": tuple(prices),
            "review": tuple(reviews),
            "review_sentiment": tuple(sentiments),
            "review_aspect_sentiment": tuple(aspects),
        }
    )
    result = PreparedSilverRows(tables)
    validate_candidate_rows(result)
    return result


def build_scd2_versions(
    rows: Iterable[Mapping[str, Any]],
) -> tuple[dict[str, Any], ...]:
    """Close half-open source-place intervals; reject same-time conflicts."""
    ordered = sorted(
        (dict(row) for row in rows),
        key=lambda r: (
            r["place_id"],
            r["effective_from_utc"],
            r["attribute_hash"],
            r["first_seen_source_record_sk"],
        ),
    )
    output: list[dict[str, Any]] = []
    for row in ordered:
        row["effective_to_utc"] = None
        row["is_current"] = True
        prior = (
            output[-1] if output and output[-1]["place_id"] == row["place_id"] else None
        )
        if prior and prior["effective_from_utc"] == row["effective_from_utc"]:
            if prior["attribute_hash"] != row["attribute_hash"]:
                raise ValueError("same-time SCD2 attribute conflict")
            # Identical observations at the same instant describe one version.
            # Keep its identity deterministic; observation lineage remains in
            # source_record_place for every source record.
            continue
        if prior:
            prior["effective_to_utc"] = row["effective_from_utc"]
            prior["is_current"] = False
        output.append(row)
    return tuple(output)


KEYS = {
    "source_record": ("source_record_sk",),
    "source_place": ("source_place_version_sk",),
    "source_record_place": ("source_record_place_sk",),
    "place_rating_observation": ("rating_observation_sk",),
    "place_rating_aspect_observation": ("rating_aspect_observation_sk",),
    "place_price_observation": ("price_observation_sk",),
    "review": ("review_sk",),
    "review_sentiment": ("review_sk", "enrichment_generation_id"),
    "review_aspect_sentiment": ("review_sk", "enrichment_generation_id", "aspect_code"),
    "data_quality_issue": ("quality_issue_sk",),
}


def validate_candidate_rows(rows: PreparedSilverRows) -> None:
    if set(rows.tables) != set(SILVER_TABLES):
        raise ValueError("candidate table set is incomplete")
    for table, values in rows.tables.items():
        keys = [tuple(row[field] for field in KEYS[table]) for row in values]
        if len(keys) != len(set(keys)):
            raise ValueError(f"duplicate logical key in {table}")
    source_keys = {row["source_record_sk"] for row in rows.tables["source_record"]}
    review_keys = {row["review_sk"] for row in rows.tables["review"]}
    for table in ("source_record_place", "place_rating_observation", "review"):
        if any(
            row["source_record_sk"] not in source_keys for row in rows.tables[table]
        ):
            raise ValueError(f"broken source_record relationship in {table}")
    for table in ("review_sentiment", "review_aspect_sentiment"):
        if any(row["review_sk"] not in review_keys for row in rows.tables[table]):
            raise ValueError(f"broken review relationship in {table}")


NATIVE_NORMALIZATION_CONTRACT = "tripadvisor-native-silver-v2-v1"


def native_build_id(bronze_pins) -> str:
    pins = tuple(sorted(bronze_pins, key=lambda pin: pin.manifest_key))
    if not pins or len({p.manifest_key for p in pins}) != len(pins):
        raise ValueError("Unique pinned Bronze manifests are required")
    if len({p.parquet_key for p in pins}) != len(pins):
        raise ValueError("Duplicate pinned Bronze Parquet objects")
    for pin in pins:
        for digest in (pin.manifest_sha256, pin.parquet_sha256):
            if re.fullmatch(r"sha256:[0-9a-f]{64}", digest) is None:
                raise ValueError("Bronze pin requires an exact SHA-256")
    return sha256_fingerprint(
        {
            "contract": NATIVE_NORMALIZATION_CONTRACT,
            "bronze_objects": [asdict(pin) for pin in pins],
        }
    )


def build_native_candidate_manifest(rows: PreparedSilverRows, *, bronze_pins):
    """Reuse CandidateManifest without pretending native normalization is enrichment."""
    validate_candidate_rows(rows)
    pins = tuple(sorted(bronze_pins, key=lambda pin: pin.manifest_key))
    build_id = native_build_id(pins)
    if any(
        row.get("silver_build_id") != build_id
        for values in rows.tables.values()
        for row in values
    ):
        raise ValueError("Native rows/input build identity mismatch")
    if rows.tables["review_sentiment"] or rows.tables["review_aspect_sentiment"]:
        raise ValueError("Native normalization manifest must not contain predictions")
    # Convert the four-field input pins explicitly into the existing two-field
    # artifact references. Include manifest bytes as well as Parquet bytes.
    objects = tuple(
        sorted(
            (
                BronzeObjectPin(f"s3://{key}", digest)
                for pin in pins
                for key, digest in (
                    (pin.manifest_key, pin.manifest_sha256),
                    (pin.parquet_key, pin.parquet_sha256),
                )
            ),
            key=lambda pin: pin.object_uri,
        )
    )
    identity = {
        "manifest_version": NATIVE_NORMALIZATION_CONTRACT,
        "build_id": build_id,
        "source_id": "tripadvisor",
        "bronze_objects": [asdict(pin) for pin in objects],
        "enrichment_snapshots": [],
        "taxonomy_artifact_fingerprint": "",
        "taxonomy_mapping_fingerprint": "",
        "taxonomy_approval_record_fingerprint": "",
        "evidence_manifest_hash": "",
        "preprocessing_provenance": "NOT_APPLICABLE_NATIVE_NORMALIZATION",
        "table_payloads": {
            table: {
                "row_count": len(values),
                "payload_hash": table_payload_hash(values, KEYS[table]),
            }
            for table, values in sorted(rows.tables.items())
        },
    }
    return CandidateManifest(
        **{**identity, "bronze_objects": objects, "enrichment_snapshots": ()},
        manifest_hash=sha256_fingerprint(identity),
    )


def build_candidate_manifest(
    rows: PreparedSilverRows,
    *,
    bronze_objects: Iterable[BronzeObjectPin],
    enrichment_snapshots: Iterable[SnapshotPin],
    taxonomy_artifact_fingerprint: str,
    taxonomy_mapping_fingerprint: str,
    taxonomy_approval_record: Mapping[str, Any],
    evidence_manifest_hash: str,
) -> CandidateManifest:
    validate_candidate_rows(rows)
    objects = tuple(sorted(set(bronze_objects), key=lambda item: item.object_uri))
    snapshots = tuple(sorted(set(enrichment_snapshots), key=lambda item: item.table))
    if not objects or not snapshots:
        raise ValueError("complete Bronze and enrichment pins are required")
    required_snapshots = {
        "review_sentiment",
        "review_aspect_sentiment",
        "review_enrichment_run",
    }
    if {item.table for item in snapshots} != required_snapshots:
        raise ValueError("enrichment snapshot set is incomplete")
    if len(objects) != len({item.object_uri for item in objects}):
        raise ValueError("Bronze object pins are ambiguous")
    if any(not item.sha256.startswith("sha256:") for item in objects):
        raise ValueError("Bronze object hash is invalid")
    if (
        taxonomy_approval_record.get("approval_status") != "approved"
        or taxonomy_approval_record.get("approval_scope")
        != "tripadvisor_enrichment_reuse_only"
        or taxonomy_approval_record.get("approved_artifact_fingerprint")
        != taxonomy_artifact_fingerprint
        or taxonomy_approval_record.get("approved_mapping_fingerprint")
        != taxonomy_mapping_fingerprint
    ):
        raise ValueError("taxonomy approval binding is invalid")
    approval_fp = sha256_fingerprint(taxonomy_approval_record)
    table_payloads = {
        table: {
            "row_count": len(values),
            "payload_hash": table_payload_hash(values, KEYS[table]),
        }
        for table, values in sorted(rows.tables.items())
    }
    row_build_ids = {
        str(row["silver_build_id"]) for values in rows.tables.values() for row in values
    }
    if len(row_build_ids) != 1:
        raise ValueError("candidate rows must share one input build identity")
    build_id = row_build_ids.pop()
    if re.fullmatch(r"sha256:[0-9a-f]{64}", build_id) is None:
        raise ValueError("candidate build identity must be a SHA-256 fingerprint")
    identity = {
        "manifest_version": "tripadvisor-silver-v2-candidate-v1",
        "build_id": build_id,
        "source_id": "tripadvisor",
        "bronze_objects": [asdict(v) for v in objects],
        "enrichment_snapshots": [asdict(v) for v in snapshots],
        "taxonomy_artifact_fingerprint": taxonomy_artifact_fingerprint,
        "taxonomy_mapping_fingerprint": taxonomy_mapping_fingerprint,
        "taxonomy_approval_record_fingerprint": approval_fp,
        "evidence_manifest_hash": evidence_manifest_hash,
        "preprocessing_provenance": PREPROCESSING_PROVENANCE,
        "table_payloads": table_payloads,
    }
    return CandidateManifest(**identity, manifest_hash=sha256_fingerprint(identity))


def dry_run_write_plan(manifest: CandidateManifest) -> DryRunWritePlan:
    return DryRunWritePlan(
        manifest.build_id,
        "travel.silver_v2",
        SILVER_TABLES,
        {
            name: int(value["row_count"])
            for name, value in manifest.table_payloads.items()
        },
        manifest.manifest_hash,
    )


__all__ = [
    "BronzeObjectPin",
    "CandidateManifest",
    "DryRunWritePlan",
    "PreparedSilverRows",
    "SnapshotPin",
    "TripAdvisorBronzeRecord",
    "build_candidate_manifest",
    "build_scd2_versions",
    "dry_run_write_plan",
    "prepare_tripadvisor_rows",
    "table_payload_hash",
    "validate_candidate_rows",
]
