"""Native TripAdvisor Bronze v2 -> sentiment candidate preparation.

This module deliberately has no Silver v1 reader and no persistence adapter.
It reuses the existing Bronze reader, ViSoBERT classifier, segmenter, and
identity functions, then projects deterministic native v2 predictions.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from travel_intelligence.ingestion.bronze_read import (
    BronzeConsistencyError,
    BronzeObjectPin,
    BronzeSnapshotReader,
)
from travel_intelligence.sentiment.contracts import text_hash
from travel_intelligence.sentiment.enrichment import (
    AspectSegmenter,
    EnrichmentBatch,
    SentimentClassifier,
    enrich_reviews,
    validate_text,
)
from travel_intelligence.sentiment.reuse_config import load_taxonomy_mapping
from travel_intelligence.silver.normalization import source_record_id
from travel_intelligence.silver.tripadvisor_source import (
    TripAdvisorReviewOccurrence,
    review_occurrence_id,
)

NATIVE_PREPROCESSING_VERSION = "tripadvisor-visobert-preprocessing-v1"
NATIVE_AGGREGATION_METHOD = "max_confidence_then_segment_hash_ordinal_id"
TAXONOMY_PROVENANCE = "ASSIGNED_CURRENT_TAXONOMY"


@dataclass(frozen=True)
class NativePreprocessingContract:
    version: str
    model_input: str
    whitespace: str
    unicode: str
    casing: str
    chunking: str
    fingerprint: str


@dataclass(frozen=True)
class NativeReviewSentiment:
    review_sk: str
    enrichment_generation_id: str
    review_sentiment_id: str
    sentiment_label: str
    confidence: float
    input_text_hash: str
    model_id: str
    model_fingerprint: str
    model_artifact_fingerprint: str
    config_fingerprint: str
    preprocessing_version: str
    preprocessing_fingerprint: str
    processing_run_id: str


@dataclass(frozen=True)
class NativeAspectSegment:
    aspect_sentiment_id: str
    review_sentiment_id: str
    review_sk: str
    aspect_code: str
    sentiment_label: str
    confidence: float
    segment_text_hash: str
    segment_ordinal: int


@dataclass(frozen=True)
class NativeReviewAspectSentiment:
    review_sk: str
    enrichment_generation_id: str
    aspect_code: str
    aspect_sentiment_id: str
    sentiment_label: str
    confidence: float
    mention_count: int
    aggregation_method: str
    input_text_hash: str
    taxonomy_version: str
    taxonomy_mapping_fingerprint: str
    taxonomy_provenance: str


@dataclass(frozen=True)
class NativeExclusion:
    evidence_id: str
    review_sk: str
    stage: str
    reason_code: str
    evidence: Mapping[str, Any]


@dataclass(frozen=True)
class NativeEnrichmentResult:
    occurrences: tuple[TripAdvisorReviewOccurrence, ...]
    review_sentiments: tuple[NativeReviewSentiment, ...]
    aspect_segments: tuple[NativeAspectSegment, ...]
    aspect_sentiments: tuple[NativeReviewAspectSentiment, ...]
    exclusions: tuple[NativeExclusion, ...]


@dataclass(frozen=True)
class NativeReviewInput:
    occurrence: TripAdvisorReviewOccurrence
    raw_review_id: str | None
    review_title: str | None
    review_rating: float | None
    language_code: str | None


def canonical_json(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")


def sha256(value: bytes) -> str:
    return "sha256:" + hashlib.sha256(value).hexdigest()


def native_preprocessing_contract() -> NativePreprocessingContract:
    """Describe the behavior the existing native inference code performs.

    Model input preserves the validated Bronze string byte-for-byte. Matching
    is case-insensitive inside ``AspectSegmenter``; the model text is not
    lowercased even though the historical pipeline YAML has a ``lowercase``
    matching flag.
    """
    payload = {
        "version": NATIVE_PREPROCESSING_VERSION,
        "model_input": "validated_nonempty_bronze_review_text",
        "whitespace": "preserve",
        "unicode": "preserve_no_normalization",
        "casing": "preserve_for_model_case_insensitive_aspect_matching",
        "chunking": (
            "preserve_full_text_when_within_token_budget_else_token_id_chunks"
        ),
    }
    return NativePreprocessingContract(
        **payload, fingerprint=sha256(canonical_json(payload))
    )


def model_artifact_fingerprint(path: str | Path) -> str:
    root = Path(path).resolve()
    if not root.is_dir():
        raise ValueError(f"model artifact directory is missing: {root}")
    digest = hashlib.sha256()
    # Transformers may create mutable cache/lock metadata below the local
    # artifact. It is not consumed by ``from_pretrained(local_files_only)``
    # and must not change the pinned model identity.
    files = sorted(
        item
        for item in root.rglob("*")
        if item.is_file()
        and not any(part.startswith(".") for part in item.relative_to(root).parts)
        and item.name not in {"README.md"}
    )
    if not files:
        raise ValueError("model artifact directory is empty")
    for item in files:
        relative = item.relative_to(root).as_posix().encode("utf-8")
        digest.update(len(relative).to_bytes(8, "big"))
        digest.update(relative)
        data = item.read_bytes()
        digest.update(len(data).to_bytes(8, "big"))
        digest.update(data)
    return "sha256:" + digest.hexdigest()


def enrichment_generation_id(
    *,
    model_id: str,
    model_fingerprint: str,
    model_artifact_fingerprint: str,
    config_fingerprint: str,
    preprocessing_fingerprint: str,
    taxonomy_mapping_fingerprint: str,
) -> str:
    return sha256(
        canonical_json(
            {
                "contract_version": "tripadvisor-native-enrichment-v2",
                "model_id": model_id,
                "model_fingerprint": model_fingerprint,
                "model_artifact_fingerprint": model_artifact_fingerprint,
                "config_fingerprint": config_fingerprint,
                "preprocessing_fingerprint": preprocessing_fingerprint,
                "taxonomy_mapping_fingerprint": taxonomy_mapping_fingerprint,
                "aggregation_method": NATIVE_AGGREGATION_METHOD,
            }
        )
    )


def assemble_native_occurrences(
    reader: BronzeSnapshotReader, pins: Iterable[BronzeObjectPin]
) -> tuple[TripAdvisorReviewOccurrence, ...]:
    """Read only explicitly pinned Bronze v2 objects and preserve occurrences."""
    return tuple(
        item.occurrence for item in assemble_native_review_inputs(reader, pins)
    )


def assemble_native_review_inputs(
    reader: BronzeSnapshotReader, pins: Iterable[BronzeObjectPin]
) -> tuple[NativeReviewInput, ...]:
    """Read typed review inputs plus nullable Bronze business attributes."""
    output: list[TripAdvisorReviewOccurrence] = []
    inputs: list[NativeReviewInput] = []
    seen: set[tuple[str, int, int]] = set()
    for row in reader.records(tuple(pins)):
        if row.get("source_id") != "tripadvisor":
            raise BronzeConsistencyError("native enrichment is TripAdvisor-only")
        payload = json.loads(str(row["payload_json"]))
        reviews = payload.get("reviews")
        if not isinstance(reviews, list):
            raise BronzeConsistencyError("Bronze reviews payload is not a list")
        batch_id = str(row["batch_id"])
        source_row_index = int(row["source_row_index"])
        source_sk = source_record_id("tripadvisor", batch_id, source_row_index)
        for ordinal, review in enumerate(reviews):
            if not isinstance(review, Mapping):
                raise BronzeConsistencyError("Bronze review payload is not an object")
            try:
                review_text = validate_text(
                    review.get("detail_review"), field="detail_review"
                )
            except ValueError as error:
                raise BronzeConsistencyError(str(error)) from error
            identity = (batch_id, source_row_index, ordinal)
            if identity in seen:
                raise BronzeConsistencyError("duplicate Bronze review occurrence")
            seen.add(identity)
            occurrence = TripAdvisorReviewOccurrence(
                    review_id=review_occurrence_id(source_sk, ordinal),
                    review_ordinal=ordinal,
                    review_text=review_text,
                    source_record_sk=source_sk,
                    source_id="tripadvisor",
                    batch_id=batch_id,
                    source_row_index=source_row_index,
                    source_record_id=row.get("source_record_id"),
                    place_id=None,
                    source_uri=row.get("source_uri"),
                    source_release_id=batch_id,
                )
            output.append(occurrence)
            rating = review.get("rating")
            if rating is not None and (
                isinstance(rating, bool) or not isinstance(rating, (int, float))
            ):
                raise BronzeConsistencyError("Bronze review rating is not numeric")
            inputs.append(
                NativeReviewInput(
                    occurrence=occurrence,
                    raw_review_id=(
                        str(review["index"])
                        if review.get("index") is not None
                        else None
                    ),
                    review_title=(
                        str(review["key_review"])
                        if review.get("key_review") is not None
                        else None
                    ),
                    review_rating=float(rating) if rating is not None else None,
                    language_code=(
                        str(review["language"])
                        if review.get("language") is not None
                        else None
                    ),
                )
            )
    inputs_by_id = {item.occurrence.review_id: item for item in inputs}
    ordered = tuple(
        sorted(
            output,
            key=lambda item: (
                item.batch_id,
                item.source_row_index,
                item.review_ordinal,
            ),
        )
    )
    return tuple(inputs_by_id[item.review_id] for item in ordered)


def native_silver_enrichment_rows(
    result: NativeEnrichmentResult,
    inputs: Sequence[NativeReviewInput],
    *,
    build_id: str,
    source_record_place: Mapping[str, str | None],
) -> Mapping[str, tuple[Mapping[str, Any], ...]]:
    """Project native results into the three Silver v2 enrichment tables.

    The returned canonical rows use generic prediction-ID columns. They can be
    inserted into an otherwise Bronze-derived ``PreparedSilverRows`` and then
    passed through the existing candidate validator/writer.
    """
    if not build_id:
        raise ValueError("build_id is required")
    by_review = {item.occurrence.review_id: item for item in inputs}
    sentiments = {item.review_sk: item for item in result.review_sentiments}
    if len(sentiments) != len(result.review_sentiments):
        raise ValueError("duplicate native review sentiment")
    reviews: list[dict[str, Any]] = []
    sentiment_rows: list[dict[str, Any]] = []
    for review_sk, sentiment in sorted(sentiments.items()):
        item = by_review.get(review_sk)
        if item is None:
            raise ValueError("native result has no Bronze review input")
        occurrence = item.occurrence
        if sentiment.input_text_hash != text_hash(occurrence.review_text):
            raise ValueError("native result text hash differs from Bronze")
        reviews.append(
            {
                "review_sk": review_sk,
                "source_record_sk": occurrence.source_record_sk,
                "review_ordinal": occurrence.review_ordinal,
                "raw_review_id": item.raw_review_id,
                "logical_review_id": None,
                "place_id": source_record_place.get(occurrence.source_record_sk),
                "review_title": item.review_title,
                "review_text": occurrence.review_text,
                "review_rating": item.review_rating,
                "rating_scale": None,
                "language_code": item.language_code,
                "review_created_at_utc": None,
                "event_at_utc": None,
                "quality_status": "native_enrichment_succeeded",
                "dedup_status": "not_deduplicated",
                "enrichment_generation_id": sentiment.enrichment_generation_id,
                "silver_build_id": build_id,
            }
        )
        sentiment_rows.append(
            {
                "review_sk": review_sk,
                "enrichment_generation_id": sentiment.enrichment_generation_id,
                "review_sentiment_id": sentiment.review_sentiment_id,
                "sentiment_label": sentiment.sentiment_label,
                "confidence": sentiment.confidence,
                "input_text_hash": sentiment.input_text_hash,
                "model_id": sentiment.model_id,
                "model_fingerprint": sentiment.model_fingerprint,
                "config_fingerprint": sentiment.config_fingerprint,
                "processing_run_id": sentiment.processing_run_id,
                "preprocessing_provenance": "EXPLICIT_NATIVE_CONTRACT",
                "silver_build_id": build_id,
            }
        )
    aspect_rows = tuple(
        {
            "review_sk": item.review_sk,
            "enrichment_generation_id": item.enrichment_generation_id,
            "aspect_code": item.aspect_code,
            "aspect_sentiment_id": item.aspect_sentiment_id,
            "sentiment_label": item.sentiment_label,
            "confidence": item.confidence,
            "mention_count": item.mention_count,
            "aggregation_method": item.aggregation_method,
            "input_text_hash": item.input_text_hash,
            "taxonomy_version": item.taxonomy_version,
            "taxonomy_mapping_fingerprint": item.taxonomy_mapping_fingerprint,
            "taxonomy_provenance": item.taxonomy_provenance,
            "silver_build_id": build_id,
        }
        for item in result.aspect_sentiments
    )
    eligible = set(sentiments)
    if any(row["review_sk"] not in eligible for row in aspect_rows):
        raise ValueError("native aspect has no eligible review parent")
    return {
        "review": tuple(reviews),
        "review_sentiment": tuple(sentiment_rows),
        "review_aspect_sentiment": aspect_rows,
    }


def attach_native_enrichment_to_candidate(
    base_rows: Any,
    enrichment_rows: Mapping[str, tuple[Mapping[str, Any], ...]],
) -> Any:
    """Attach native rows to the existing ten-table candidate interface.

    ``base_rows`` must be the Bronze-derived business candidate with empty
    enrichment tables. The local import avoids coupling model primitives to
    Spark while returning the exact ``PreparedSilverRows`` writer contract.
    """
    from travel_intelligence.silver.tripadvisor_v2 import (
        SILVER_TABLES,
        PreparedSilverRows,
        validate_candidate_rows,
    )

    if not isinstance(base_rows, PreparedSilverRows):
        raise TypeError("base_rows must be PreparedSilverRows")
    expected = {"review", "review_sentiment", "review_aspect_sentiment"}
    if set(enrichment_rows) != expected:
        raise ValueError("native enrichment table set is incomplete")
    if set(base_rows.tables) != set(SILVER_TABLES):
        raise ValueError("base candidate table set is incomplete")
    if any(base_rows.tables[name] for name in expected):
        raise ValueError("base candidate enrichment tables must be empty")
    tables = dict(base_rows.tables)
    tables.update(enrichment_rows)
    candidate = PreparedSilverRows(tables)
    validate_candidate_rows(candidate)
    return candidate


def _exclusion(
    review_sk: str, stage: str, reason_code: str, evidence: Mapping[str, Any]
) -> NativeExclusion:
    forbidden = {"review_text", "segment_text", "detail_review", "raw_text"}
    if forbidden.intersection(evidence):
        raise ValueError("raw text is forbidden in exclusion evidence")
    safe = {str(key): evidence[key] for key in sorted(evidence)}
    evidence_id = sha256(
        canonical_json(
            {
                "review_sk": review_sk,
                "stage": stage,
                "reason_code": reason_code,
                "evidence": safe,
            }
        )
    )
    return NativeExclusion(evidence_id, review_sk, stage, reason_code, safe)


def _valid_confidence(value: Any) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(float(value))
        and 0 <= float(value) <= 1
    )


def project_native_predictions(
    batch: EnrichmentBatch,
    occurrences: Sequence[TripAdvisorReviewOccurrence],
    *,
    generation_id: str,
    model_artifact_hash: str,
    preprocessing: NativePreprocessingContract,
    taxonomy_path: str | Path,
) -> NativeEnrichmentResult:
    taxonomy = load_taxonomy_mapping(taxonomy_path)
    mapping = taxonomy.artifact.mappings
    by_review = {item.review_id: item for item in occurrences}
    reviews: list[NativeReviewSentiment] = []
    segments: list[NativeAspectSegment] = []
    exclusions: list[NativeExclusion] = []
    review_rows: dict[str, Mapping[str, Any]] = {}
    for row in batch.review_rows:
        review_sk = str(row["review_id"])
        if review_sk not in by_review:
            raise ValueError("native prediction has an unknown Bronze parent")
        if not _valid_confidence(row.get("confidence")):
            exclusions.append(
                _exclusion(
                    review_sk,
                    "review_inference",
                    "INVALID_CONFIDENCE",
                    {"review_sentiment_id": row["review_sentiment_id"]},
                )
            )
            continue
        if review_sk in review_rows:
            raise ValueError("duplicate native review prediction")
        review_rows[review_sk] = row
        reviews.append(
            NativeReviewSentiment(
                review_sk=review_sk,
                enrichment_generation_id=generation_id,
                review_sentiment_id=str(row["review_sentiment_id"]),
                sentiment_label=str(row["sentiment_label"]),
                confidence=float(row["confidence"]),
                input_text_hash=str(row["review_text_hash"]),
                model_id=str(row["model_id"]),
                model_fingerprint=str(row["model_fingerprint"]),
                model_artifact_fingerprint=model_artifact_hash,
                config_fingerprint=str(row["config_fingerprint"]),
                preprocessing_version=preprocessing.version,
                preprocessing_fingerprint=preprocessing.fingerprint,
                processing_run_id=str(row["processing_run_id"]),
            )
        )

    grouped: dict[tuple[str, str], list[NativeAspectSegment]] = defaultdict(list)
    segment_ids: set[str] = set()
    for row in batch.aspect_rows:
        review_sk = str(row["review_id"])
        aspect = str(row["aspect"])
        mapped = mapping.get(aspect)
        segment_id = str(row["aspect_sentiment_id"])
        if segment_id in segment_ids:
            exclusions.append(
                _exclusion(
                    review_sk,
                    "aspect_aggregation",
                    "DUPLICATE_SEGMENT_IDENTITY",
                    {"aspect_sentiment_id": segment_id},
                )
            )
            continue
        segment_ids.add(segment_id)
        if review_sk not in review_rows:
            exclusions.append(
                _exclusion(
                    review_sk,
                    "aspect_aggregation",
                    "ORPHAN_ASPECT",
                    {"aspect_sentiment_id": segment_id},
                )
            )
            continue
        if mapped is None:
            exclusions.append(
                _exclusion(
                    review_sk,
                    "taxonomy",
                    "TAXONOMY_UNMAPPED",
                    {"aspect_sentiment_id": segment_id, "aspect": aspect},
                )
            )
            continue
        if not _valid_confidence(row.get("confidence")):
            exclusions.append(
                _exclusion(
                    review_sk,
                    "aspect_aggregation",
                    "INVALID_CONFIDENCE",
                    {"aspect_sentiment_id": segment_id},
                )
            )
            continue
        segment = NativeAspectSegment(
            aspect_sentiment_id=segment_id,
            review_sentiment_id=str(row["review_sentiment_id"]),
            review_sk=review_sk,
            aspect_code=str(mapped),
            sentiment_label=str(row["sentiment_label"]),
            confidence=float(row["confidence"]),
            segment_text_hash=str(row["segment_text_hash"]),
            segment_ordinal=int(row["segment_ordinal"]),
        )
        segments.append(segment)
        grouped[(review_sk, str(mapped))].append(segment)

    winners: list[NativeReviewAspectSentiment] = []
    review_text_hashes = {
        item.review_sk: item.input_text_hash for item in reviews
    }
    for (review_sk, aspect), members in sorted(grouped.items()):
        ranked = sorted(
            members,
            key=lambda item: (
                -item.confidence,
                item.segment_text_hash,
                item.segment_ordinal,
                item.aspect_sentiment_id,
            ),
        )
        winner = ranked[0]
        winners.append(
            NativeReviewAspectSentiment(
                review_sk=review_sk,
                enrichment_generation_id=generation_id,
                aspect_code=aspect,
                aspect_sentiment_id=winner.aspect_sentiment_id,
                sentiment_label=winner.sentiment_label,
                confidence=winner.confidence,
                mention_count=len(members),
                aggregation_method=NATIVE_AGGREGATION_METHOD,
                input_text_hash=review_text_hashes[review_sk],
                taxonomy_version=taxonomy.artifact.version,
                taxonomy_mapping_fingerprint=taxonomy.mapping_fingerprint,
                taxonomy_provenance=TAXONOMY_PROVENANCE,
            )
        )
    for row in batch.exclusions:
        subject = str(row.get("review_id") or "unknown")
        exclusions.append(
            _exclusion(
                subject,
                "preprocessing",
                "NATIVE_INFERENCE_EXCLUDED",
                {"reason": str(row.get("reason") or "unknown")},
            )
        )
    return NativeEnrichmentResult(
        tuple(occurrences),
        tuple(sorted(reviews, key=lambda item: item.review_sk)),
        tuple(
            sorted(
                segments,
                key=lambda item: (
                    item.review_sk,
                    item.aspect_code,
                    item.segment_text_hash,
                    item.segment_ordinal,
                    item.aspect_sentiment_id,
                ),
            )
        ),
        tuple(
            sorted(
                winners, key=lambda item: (item.review_sk, item.aspect_code)
            )
        ),
        tuple(sorted(exclusions, key=lambda item: item.evidence_id)),
    )


def run_native_enrichment(
    occurrences: Sequence[TripAdvisorReviewOccurrence],
    classifier: SentimentClassifier,
    segmenter: AspectSegmenter,
    *,
    config_fingerprint: str,
    processing_run_id: str,
    processed_at: datetime,
    model_artifact_hash: str,
    taxonomy_path: str | Path,
) -> NativeEnrichmentResult:
    if processed_at.tzinfo is None or processed_at.utcoffset() is None:
        raise ValueError("processed_at must be UTC-aware")
    timestamp = processed_at.astimezone(timezone.utc).replace(tzinfo=None)
    preprocessing = native_preprocessing_contract()
    taxonomy = load_taxonomy_mapping(taxonomy_path)
    generation_id = enrichment_generation_id(
        model_id=classifier.model_id,
        model_fingerprint=classifier.model_fingerprint,
        model_artifact_fingerprint=model_artifact_hash,
        config_fingerprint=config_fingerprint,
        preprocessing_fingerprint=preprocessing.fingerprint,
        taxonomy_mapping_fingerprint=taxonomy.mapping_fingerprint,
    )
    batch = enrich_reviews(
        occurrences,
        classifier,
        segmenter,
        config_fingerprint=config_fingerprint,
        processing_run_id=processing_run_id,
        processed_at=timestamp,
    )
    return project_native_predictions(
        batch,
        occurrences,
        generation_id=generation_id,
        model_artifact_hash=model_artifact_hash,
        preprocessing=preprocessing,
        taxonomy_path=taxonomy_path,
    )


def result_fingerprint(result: NativeEnrichmentResult) -> str:
    def rows(values: Sequence[Any]) -> list[dict[str, Any]]:
        return [dict(value.__dict__) for value in values]

    return sha256(
        canonical_json(
            {
                "review_sentiments": rows(result.review_sentiments),
                "aspect_segments": rows(result.aspect_segments),
                "aspect_sentiments": rows(result.aspect_sentiments),
                "exclusions": rows(result.exclusions),
            }
        )
    )


__all__ = [
    "NativeEnrichmentResult",
    "NativePreprocessingContract",
    "NativeReviewInput",
    "assemble_native_occurrences",
    "assemble_native_review_inputs",
    "attach_native_enrichment_to_candidate",
    "enrichment_generation_id",
    "model_artifact_fingerprint",
    "native_preprocessing_contract",
    "native_silver_enrichment_rows",
    "project_native_predictions",
    "result_fingerprint",
    "run_native_enrichment",
]
