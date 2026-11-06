"""Pure TripAdvisor legacy-enrichment reuse rules.

This module deliberately has no Spark, catalog, object-storage, or model runtime
dependency.  Callers must provide rows read from pinned snapshots; the
functions here only validate, reconcile, and select them.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any

from travel_intelligence.sentiment.contracts import text_hash
from travel_intelligence.silver.normalization import _id, source_record_id
from travel_intelligence.silver.tripadvisor_source import review_occurrence_id

PREPROCESSING_PROVENANCE = "INFERRED_FROM_CURRENT_CODE"
TAXONOMY_PROVENANCE = "ASSIGNED_CURRENT_TAXONOMY"
TRIPADVISOR_SOURCE_ID = "tripadvisor"


class ReasonCode(StrEnum):
    BRONZE_IDENTITY_MISSING = "BRONZE_IDENTITY_MISSING"
    BRONZE_IDENTITY_AMBIGUOUS = "BRONZE_IDENTITY_AMBIGUOUS"
    PREDICTION_MISSING = "PREDICTION_MISSING"
    PREDICTION_DUPLICATE = "PREDICTION_DUPLICATE"
    TEXT_HASH_MISMATCH = "TEXT_HASH_MISMATCH"
    RUN_LEDGER_AMBIGUOUS = "RUN_LEDGER_AMBIGUOUS"
    RUN_NOT_COMMITTED = "RUN_NOT_COMMITTED"
    RUN_COUNT_MISMATCH = "RUN_COUNT_MISMATCH"
    RUN_SNAPSHOT_MISSING = "RUN_SNAPSHOT_MISSING"
    GENERATION_TIMESTAMP_MISSING = "GENERATION_TIMESTAMP_MISSING"
    RUN_METADATA_MISMATCH = "RUN_METADATA_MISMATCH"
    AMBIGUOUS_GENERATION = "AMBIGUOUS_GENERATION"
    PREPROCESSING_METADATA_MISSING = "PREPROCESSING_METADATA_MISSING"
    PREPROCESSING_INCOMPATIBLE = "PREPROCESSING_INCOMPATIBLE"
    TAXONOMY_ARTIFACT_INVALID = "TAXONOMY_ARTIFACT_INVALID"
    TAXONOMY_NOT_APPROVED = "TAXONOMY_NOT_APPROVED"
    TAXONOMY_UNMAPPED = "TAXONOMY_UNMAPPED"
    TAXONOMY_AMBIGUOUS = "TAXONOMY_AMBIGUOUS"
    INVALID_CONFIDENCE = "INVALID_CONFIDENCE"
    INVALID_SENTIMENT_LABEL = "INVALID_SENTIMENT_LABEL"
    ORPHAN_ASPECT = "ORPHAN_ASPECT"
    ASPECT_METADATA_MISMATCH = "ASPECT_METADATA_MISMATCH"
    DUPLICATE_SEGMENT_IDENTITY = "DUPLICATE_SEGMENT_IDENTITY"
    AMBIGUOUS_ASPECT_WINNER = "AMBIGUOUS_ASPECT_WINNER"


@dataclass(frozen=True, order=True)
class ReviewIdentity:
    source_id: str
    batch_id: str
    source_row_index: int
    source_record_sk: str
    review_ordinal: int
    review_id: str

    @property
    def subject_id(self) -> str:
        return self.review_id


@dataclass(frozen=True)
class BronzeReview:
    identity: ReviewIdentity
    review_text_hash: str


@dataclass(frozen=True)
class LegacySentiment:
    review_sentiment_id: str
    review_id: str
    source_record_sk: str
    source_id: str
    batch_id: str
    source_row_index: int
    review_text_hash: str
    sentiment_label: str
    confidence: float | None
    model_id: str
    model_fingerprint: str
    config_fingerprint: str
    processing_run_id: str
    source_release_id: str


@dataclass(frozen=True)
class EnrichmentRun:
    processing_run_id: str
    source_id: str
    source_release_id: str
    status: str
    model_id: str
    model_fingerprint: str
    config_fingerprint: str
    expected_review_count: int
    actual_review_count: int
    expected_aspect_count: int
    actual_aspect_count: int
    review_snapshot_id: str | None
    aspect_snapshot_id: str | None
    started_at: datetime | None
    finished_at: datetime | None


@dataclass(frozen=True)
class LegacyAspectSegment:
    aspect_sentiment_id: str
    review_sentiment_id: str
    review_id: str
    source_record_sk: str
    aspect: str
    sentiment_label: str
    confidence: float | None
    segment_text_hash: str
    segment_ordinal: int
    processing_run_id: str
    model_id: str
    model_fingerprint: str
    config_fingerprint: str


@dataclass(frozen=True)
class Exclusion:
    evidence_id: str
    subject_id: str
    stage: str
    reason_code: ReasonCode
    evidence: Mapping[str, Any]
    is_blocking: bool = True


@dataclass(frozen=True)
class MatchResult:
    review: BronzeReview
    candidates: tuple[LegacySentiment, ...]
    exclusions: tuple[Exclusion, ...]


@dataclass(frozen=True)
class GenerationSelection:
    review: BronzeReview
    selected: LegacySentiment | None
    eligible: tuple[LegacySentiment, ...]
    exclusions: tuple[Exclusion, ...]


@dataclass(frozen=True)
class PreprocessingValidation:
    provenance: str
    historical_preprocessing_verified: bool
    code_commit: str | None
    evidence_fingerprint: str | None
    compatible: bool
    exclusions: tuple[Exclusion, ...]


@dataclass(frozen=True)
class TaxonomyArtifact:
    version: str
    mappings: Mapping[str, str | tuple[str, ...]]
    declared_fingerprint: str
    approved_for_publication: bool = False


@dataclass(frozen=True)
class TaxonomyMapping:
    original_label: str
    mapped_label: str | None
    artifact_version: str | None
    artifact_fingerprint: str | None
    provenance: str
    historical_taxonomy_verified: bool
    blocked_for_publication: bool
    exclusions: tuple[Exclusion, ...]


@dataclass(frozen=True)
class AspectAggregate:
    review_id: str
    review_sentiment_id: str
    mapped_aspect: str
    winning_segment: LegacyAspectSegment
    mention_count: int
    segments: tuple[LegacyAspectSegment, ...]


@dataclass(frozen=True)
class AspectAggregationResult:
    aggregates: tuple[AspectAggregate, ...]
    preserved_segments: tuple[LegacyAspectSegment, ...]
    exclusions: tuple[Exclusion, ...]


def bronze_review_identity(
    source_id: str,
    batch_id: str,
    source_row_index: int,
    review_ordinal: int,
) -> ReviewIdentity:
    """Build the exact existing length-prefixed Silver v2 identities."""
    if not source_id or not batch_id:
        raise ValueError("source_id and batch_id must be non-empty")
    if isinstance(source_row_index, bool) or not isinstance(source_row_index, int):
        raise TypeError("source_row_index must be an integer")
    if isinstance(review_ordinal, bool) or not isinstance(review_ordinal, int):
        raise TypeError("review_ordinal must be an integer")
    if source_row_index < 0 or review_ordinal < 0:
        raise ValueError("source_row_index and review_ordinal must be non-negative")
    source_sk = source_record_id(source_id, batch_id, source_row_index)
    return ReviewIdentity(
        source_id=source_id,
        batch_id=batch_id,
        source_row_index=source_row_index,
        source_record_sk=source_sk,
        review_ordinal=review_ordinal,
        review_id=review_occurrence_id(source_sk, review_ordinal),
    )


def bronze_review(
    source_id: str,
    batch_id: str,
    source_row_index: int,
    review_ordinal: int,
    review_text: str,
) -> BronzeReview:
    if not isinstance(review_text, str) or not review_text.strip():
        raise ValueError("review_text must be a non-empty string")
    return BronzeReview(
        bronze_review_identity(
            source_id, batch_id, source_row_index, review_ordinal
        ),
        text_hash(review_text),
    )


def _canonical_json(value: Any) -> str:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str
    )


def _safe_evidence(evidence: Mapping[str, Any]) -> dict[str, Any]:
    forbidden = {"review_text", "segment_text", "detail_review", "raw_text"}
    if forbidden.intersection(evidence):
        raise ValueError("raw text is forbidden in exclusion evidence")
    return {str(key): evidence[key] for key in sorted(evidence)}


def exclusion(
    *,
    subject_id: str,
    stage: str,
    reason_code: ReasonCode,
    evidence: Mapping[str, Any] | None = None,
    is_blocking: bool = True,
) -> Exclusion:
    """Create a stable, text-free exclusion record."""
    if not subject_id or not stage:
        raise ValueError("subject_id and stage must be non-empty")
    safe = _safe_evidence(evidence or {})
    evidence_id = _id(
        "enrichment-reuse-exclusion-v1",
        subject_id,
        stage,
        reason_code.value,
        _canonical_json(safe),
    )
    return Exclusion(evidence_id, subject_id, stage, reason_code, safe, is_blocking)


def match_legacy_predictions(
    reviews: Iterable[BronzeReview],
    predictions: Iterable[LegacySentiment],
) -> tuple[MatchResult, ...]:
    """Exact occurrence-and-hash matching; never fuzzy or order based."""
    review_items = tuple(reviews)
    prediction_items = tuple(predictions)
    prediction_index: dict[
        tuple[str, str, int, str, str], list[LegacySentiment]
    ] = defaultdict(list)
    for row in prediction_items:
        prediction_index[
            (
                row.source_id,
                row.batch_id,
                row.source_row_index,
                row.source_record_sk,
                row.review_id,
            )
        ].append(row)
    review_counts = Counter(item.identity for item in review_items)
    results: list[MatchResult] = []
    for review in sorted(review_items, key=lambda item: item.identity):
        subject = review.identity.subject_id
        exclusions: list[Exclusion] = []
        if review_counts[review.identity] > 1:
            exclusions.append(
                exclusion(
                    subject_id=subject,
                    stage="identity_match",
                    reason_code=ReasonCode.BRONZE_IDENTITY_AMBIGUOUS,
                    evidence={"occurrence_count": review_counts[review.identity]},
                )
            )
            results.append(MatchResult(review, (), tuple(exclusions)))
            continue
        identity_matches = prediction_index.get(
            (
                review.identity.source_id,
                review.identity.batch_id,
                review.identity.source_row_index,
                review.identity.source_record_sk,
                review.identity.review_id,
            ),
            [],
        )
        hash_matches = [
            row
            for row in identity_matches
            if row.review_text_hash == review.review_text_hash
        ]
        if identity_matches and not hash_matches:
            exclusions.append(
                exclusion(
                    subject_id=subject,
                    stage="identity_match",
                    reason_code=ReasonCode.TEXT_HASH_MISMATCH,
                    evidence={"candidate_count": len(identity_matches)},
                )
            )
        elif not identity_matches:
            exclusions.append(
                exclusion(
                    subject_id=subject,
                    stage="identity_match",
                    reason_code=ReasonCode.PREDICTION_MISSING,
                    evidence={},
                )
            )
        duplicate_ids = [
            value
            for value, count in Counter(
                row.review_sentiment_id for row in hash_matches
            ).items()
            if count > 1
        ]
        if duplicate_ids:
            exclusions.append(
                exclusion(
                    subject_id=subject,
                    stage="identity_match",
                    reason_code=ReasonCode.PREDICTION_DUPLICATE,
                    evidence={"prediction_ids": sorted(duplicate_ids)},
                )
            )
            hash_matches = []
        results.append(
            MatchResult(
                review,
                tuple(sorted(hash_matches, key=lambda row: row.review_sentiment_id)),
                tuple(exclusions),
            )
        )
    return tuple(results)


def _utc_naive(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        return value
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def _run_exclusion(
    prediction: LegacySentiment,
    run: EnrichmentRun,
) -> Exclusion | None:
    evidence = {"processing_run_id": run.processing_run_id}
    if run.status != "committed":
        return exclusion(
            subject_id=prediction.review_id,
            stage="generation_selection",
            reason_code=ReasonCode.RUN_NOT_COMMITTED,
            evidence={**evidence, "status": run.status},
        )
    if (
        run.expected_review_count != run.actual_review_count
        or run.expected_aspect_count != run.actual_aspect_count
    ):
        return exclusion(
            subject_id=prediction.review_id,
            stage="generation_selection",
            reason_code=ReasonCode.RUN_COUNT_MISMATCH,
            evidence=evidence,
        )
    if not run.review_snapshot_id or not run.aspect_snapshot_id:
        return exclusion(
            subject_id=prediction.review_id,
            stage="generation_selection",
            reason_code=ReasonCode.RUN_SNAPSHOT_MISSING,
            evidence=evidence,
        )
    if _utc_naive(run.started_at) is None or _utc_naive(run.finished_at) is None:
        return exclusion(
            subject_id=prediction.review_id,
            stage="generation_selection",
            reason_code=ReasonCode.GENERATION_TIMESTAMP_MISSING,
            evidence=evidence,
        )
    row_metadata = (
        prediction.source_id,
        prediction.source_release_id,
        prediction.model_id,
        prediction.model_fingerprint,
        prediction.config_fingerprint,
    )
    run_metadata = (
        run.source_id,
        run.source_release_id,
        run.model_id,
        run.model_fingerprint,
        run.config_fingerprint,
    )
    if row_metadata != run_metadata:
        return exclusion(
            subject_id=prediction.review_id,
            stage="generation_selection",
            reason_code=ReasonCode.RUN_METADATA_MISMATCH,
            evidence=evidence,
        )
    if prediction.sentiment_label not in {"negative", "neutral", "positive"}:
        return exclusion(
            subject_id=prediction.review_id,
            stage="generation_selection",
            reason_code=ReasonCode.INVALID_SENTIMENT_LABEL,
            evidence={"review_sentiment_id": prediction.review_sentiment_id},
        )
    if not _valid_confidence(prediction.confidence):
        return exclusion(
            subject_id=prediction.review_id,
            stage="generation_selection",
            reason_code=ReasonCode.INVALID_CONFIDENCE,
            evidence={"review_sentiment_id": prediction.review_sentiment_id},
        )
    return None


def select_generation(
    match: MatchResult,
    runs: Iterable[EnrichmentRun],
) -> GenerationSelection:
    """Apply the G1 eligible-run gate and exact descending rank."""
    run_items = tuple(runs)
    by_id: dict[str, list[EnrichmentRun]] = defaultdict(list)
    for run in run_items:
        by_id[run.processing_run_id].append(run)
    eligible: list[tuple[LegacySentiment, EnrichmentRun]] = []
    exclusions = list(match.exclusions)
    for candidate in match.candidates:
        matching_runs = by_id.get(candidate.processing_run_id, [])
        if len(matching_runs) != 1:
            exclusions.append(
                exclusion(
                    subject_id=candidate.review_id,
                    stage="generation_selection",
                    reason_code=ReasonCode.RUN_LEDGER_AMBIGUOUS,
                    evidence={
                        "processing_run_id": candidate.processing_run_id,
                        "run_count": len(matching_runs),
                    },
                )
            )
            continue
        run = matching_runs[0]
        invalid = _run_exclusion(candidate, run)
        if invalid is not None:
            exclusions.append(invalid)
            continue
        eligible.append((candidate, run))
    eligible.sort(
        key=lambda pair: (
            _utc_naive(pair[1].finished_at),
            _utc_naive(pair[1].started_at),
            pair[0].processing_run_id,
            pair[0].review_sentiment_id,
        ),
        reverse=True,
    )
    if not eligible:
        return GenerationSelection(match.review, None, (), tuple(exclusions))
    best_key = (
        _utc_naive(eligible[0][1].finished_at),
        _utc_naive(eligible[0][1].started_at),
        eligible[0][0].processing_run_id,
        eligible[0][0].review_sentiment_id,
    )
    tied = [
        pair
        for pair in eligible
        if (
            _utc_naive(pair[1].finished_at),
            _utc_naive(pair[1].started_at),
            pair[0].processing_run_id,
            pair[0].review_sentiment_id,
        )
        == best_key
    ]
    if len(tied) > 1:
        exclusions.append(
            exclusion(
                subject_id=match.review.identity.subject_id,
                stage="generation_selection",
                reason_code=ReasonCode.AMBIGUOUS_GENERATION,
                evidence={"candidate_count": len(tied)},
            )
        )
        return GenerationSelection(
            match.review,
            None,
            tuple(pair[0] for pair in eligible),
            tuple(exclusions),
        )
    return GenerationSelection(
        match.review,
        eligible[0][0],
        tuple(pair[0] for pair in eligible),
        tuple(exclusions),
    )


def artifact_fingerprint(artifacts: Mapping[str, str]) -> str:
    """Fingerprint canonical path-to-SHA evidence without reading files."""
    if not artifacts or any(not key or not value for key, value in artifacts.items()):
        raise ValueError("artifact paths and hashes must be non-empty")
    return "sha256:" + hashlib.sha256(
        _canonical_json(dict(artifacts)).encode("utf-8")
    ).hexdigest()


def validate_preprocessing(
    *,
    subject_id: str,
    legacy_config_fingerprint: str | None,
    current_config_fingerprint: str | None,
    code_commit: str | None,
    artifacts: Mapping[str, str],
) -> PreprocessingValidation:
    exclusions: list[Exclusion] = []
    evidence_fp: str | None = None
    try:
        evidence_fp = artifact_fingerprint(artifacts)
    except ValueError:
        pass
    if not all(
        (
            legacy_config_fingerprint,
            current_config_fingerprint,
            code_commit,
            evidence_fp,
        )
    ):
        exclusions.append(
            exclusion(
                subject_id=subject_id,
                stage="preprocessing",
                reason_code=ReasonCode.PREPROCESSING_METADATA_MISSING,
                evidence={},
            )
        )
    elif legacy_config_fingerprint != current_config_fingerprint:
        exclusions.append(
            exclusion(
                subject_id=subject_id,
                stage="preprocessing",
                reason_code=ReasonCode.PREPROCESSING_INCOMPATIBLE,
                evidence={
                    "legacy_config_fingerprint": legacy_config_fingerprint,
                    "current_config_fingerprint": current_config_fingerprint,
                },
            )
        )
    return PreprocessingValidation(
        PREPROCESSING_PROVENANCE,
        False,
        code_commit,
        evidence_fp,
        not exclusions,
        tuple(exclusions),
    )


def taxonomy_artifact_fingerprint(
    version: str, mappings: Mapping[str, str | tuple[str, ...]]
) -> str:
    normalized = {
        key: list(value) if isinstance(value, tuple) else value
        for key, value in mappings.items()
    }
    return "sha256:" + hashlib.sha256(
        _canonical_json({"version": version, "mappings": normalized}).encode("utf-8")
    ).hexdigest()


def map_taxonomy_label(
    original_label: str,
    artifact: TaxonomyArtifact,
    *,
    expected_fingerprint: str,
) -> TaxonomyMapping:
    exclusions: list[Exclusion] = []
    actual = taxonomy_artifact_fingerprint(artifact.version, artifact.mappings)
    artifact_valid = bool(
        artifact.version
        and artifact.declared_fingerprint == actual
        and expected_fingerprint == actual
    )
    mapped: str | None = None
    if not artifact_valid:
        exclusions.append(
            exclusion(
                subject_id=original_label or "<blank-aspect>",
                stage="taxonomy",
                reason_code=ReasonCode.TAXONOMY_ARTIFACT_INVALID,
                evidence={"actual_fingerprint": actual},
            )
        )
    else:
        value = artifact.mappings.get(original_label)
        if isinstance(value, tuple):
            if len(value) == 1 and value[0]:
                mapped = value[0]
            else:
                exclusions.append(
                    exclusion(
                        subject_id=original_label or "<blank-aspect>",
                        stage="taxonomy",
                        reason_code=ReasonCode.TAXONOMY_AMBIGUOUS,
                        evidence={"mapping_count": len(value)},
                    )
                )
        elif isinstance(value, str) and value:
            mapped = value
        else:
            exclusions.append(
                exclusion(
                    subject_id=original_label or "<blank-aspect>",
                    stage="taxonomy",
                    reason_code=ReasonCode.TAXONOMY_UNMAPPED,
                    evidence={},
                )
            )
    if artifact_valid and not artifact.approved_for_publication:
        exclusions.append(
            exclusion(
                subject_id=original_label or "<blank-aspect>",
                stage="taxonomy",
                reason_code=ReasonCode.TAXONOMY_NOT_APPROVED,
                evidence={"artifact_fingerprint": actual},
            )
        )
    return TaxonomyMapping(
        original_label,
        mapped,
        artifact.version if artifact_valid else None,
        actual if artifact_valid else None,
        TAXONOMY_PROVENANCE,
        False,
        not artifact.approved_for_publication or bool(exclusions),
        tuple(exclusions),
    )


def _valid_confidence(value: float | None) -> bool:
    return (
        value is not None
        and not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(float(value))
        and 0 <= float(value) <= 1
    )


def aggregate_aspects(
    selection: GenerationSelection,
    segments: Iterable[LegacyAspectSegment],
    artifact: TaxonomyArtifact,
    *,
    expected_taxonomy_fingerprint: str,
    allowed_sentiment_labels: frozenset[str] = frozenset(
        {"negative", "neutral", "positive"}
    ),
) -> AspectAggregationResult:
    """Validate selected-generation segments and apply deterministic G4."""
    items = tuple(segments)
    exclusions = list(selection.exclusions)
    if selection.selected is None:
        return AspectAggregationResult((), items, tuple(exclusions))
    selected = selection.selected
    id_counts = Counter(item.aspect_sentiment_id for item in items)
    duplicate_ids = {key for key, count in id_counts.items() if count > 1}
    groups: dict[str, list[LegacyAspectSegment]] = defaultdict(list)
    invalid_aspects: set[str] = set()
    for segment in items:
        evidence = {"aspect_sentiment_id": segment.aspect_sentiment_id}
        if segment.aspect_sentiment_id in duplicate_ids:
            exclusions.append(
                exclusion(
                    subject_id=segment.aspect_sentiment_id,
                    stage="aspect_aggregation",
                    reason_code=ReasonCode.DUPLICATE_SEGMENT_IDENTITY,
                    evidence={
                        "duplicate_count": id_counts[segment.aspect_sentiment_id]
                    },
                )
            )
            invalid_aspects.add(segment.aspect)
            continue
        if segment.review_sentiment_id != selected.review_sentiment_id:
            exclusions.append(
                exclusion(
                    subject_id=segment.aspect_sentiment_id,
                    stage="aspect_aggregation",
                    reason_code=ReasonCode.ORPHAN_ASPECT,
                    evidence=evidence,
                )
            )
            continue
        segment_metadata = (
            segment.review_id,
            segment.source_record_sk,
            segment.processing_run_id,
            segment.model_id,
            segment.model_fingerprint,
            segment.config_fingerprint,
        )
        selected_metadata = (
            selected.review_id,
            selected.source_record_sk,
            selected.processing_run_id,
            selected.model_id,
            selected.model_fingerprint,
            selected.config_fingerprint,
        )
        if segment_metadata != selected_metadata:
            exclusions.append(
                exclusion(
                    subject_id=segment.aspect_sentiment_id,
                    stage="aspect_aggregation",
                    reason_code=ReasonCode.ASPECT_METADATA_MISMATCH,
                    evidence=evidence,
                )
            )
            continue
        if not _valid_confidence(segment.confidence):
            exclusions.append(
                exclusion(
                    subject_id=segment.aspect_sentiment_id,
                    stage="aspect_aggregation",
                    reason_code=ReasonCode.INVALID_CONFIDENCE,
                    evidence=evidence,
                )
            )
            invalid_aspects.add(segment.aspect)
            continue
        if segment.sentiment_label not in allowed_sentiment_labels:
            exclusions.append(
                exclusion(
                    subject_id=segment.aspect_sentiment_id,
                    stage="aspect_aggregation",
                    reason_code=ReasonCode.INVALID_SENTIMENT_LABEL,
                    evidence=evidence,
                )
            )
            invalid_aspects.add(segment.aspect)
            continue
        mapping = map_taxonomy_label(
            segment.aspect,
            artifact,
            expected_fingerprint=expected_taxonomy_fingerprint,
        )
        exclusions.extend(mapping.exclusions)
        if mapping.mapped_label is None:
            invalid_aspects.add(segment.aspect)
            continue
        groups[mapping.mapped_label].append(segment)
    aggregates: list[AspectAggregate] = []
    for mapped_aspect in sorted(groups):
        members = groups[mapped_aspect]
        if any(item.aspect in invalid_aspects for item in members):
            continue
        ranked = sorted(
            members,
            key=lambda item: (
                -float(item.confidence),
                item.segment_text_hash,
                item.segment_ordinal,
                item.aspect_sentiment_id,
            ),
        )
        best_key = (
            -float(ranked[0].confidence),
            ranked[0].segment_text_hash,
            ranked[0].segment_ordinal,
            ranked[0].aspect_sentiment_id,
        )
        if sum(
            (
                -float(item.confidence),
                item.segment_text_hash,
                item.segment_ordinal,
                item.aspect_sentiment_id,
            )
            == best_key
            for item in ranked
        ) > 1:
            exclusions.append(
                exclusion(
                    subject_id=selected.review_id,
                    stage="aspect_aggregation",
                    reason_code=ReasonCode.AMBIGUOUS_ASPECT_WINNER,
                    evidence={"mapped_aspect": mapped_aspect},
                )
            )
            continue
        aggregates.append(
            AspectAggregate(
                selected.review_id,
                selected.review_sentiment_id,
                mapped_aspect,
                ranked[0],
                len(members),
                tuple(ranked),
            )
        )
    return AspectAggregationResult(
        tuple(aggregates),
        tuple(sorted(items, key=lambda item: item.aspect_sentiment_id)),
        tuple(sorted(exclusions, key=lambda item: item.evidence_id)),
    )


def as_serializable(value: Any) -> dict[str, Any]:
    """Return a deterministic-friendly dataclass representation for reports."""
    if not hasattr(value, "__dataclass_fields__"):
        raise TypeError("value must be a reuse-contract dataclass")
    return asdict(value)


__all__ = [
    "AspectAggregate",
    "AspectAggregationResult",
    "BronzeReview",
    "EnrichmentRun",
    "Exclusion",
    "GenerationSelection",
    "LegacyAspectSegment",
    "LegacySentiment",
    "MatchResult",
    "PREPROCESSING_PROVENANCE",
    "PreprocessingValidation",
    "ReasonCode",
    "ReviewIdentity",
    "TAXONOMY_PROVENANCE",
    "TaxonomyArtifact",
    "TaxonomyMapping",
    "aggregate_aspects",
    "artifact_fingerprint",
    "as_serializable",
    "bronze_review",
    "bronze_review_identity",
    "exclusion",
    "map_taxonomy_label",
    "match_legacy_predictions",
    "select_generation",
    "taxonomy_artifact_fingerprint",
    "validate_preprocessing",
]
