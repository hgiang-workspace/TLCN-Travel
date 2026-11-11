"""Snapshot-pinned, read-only adapters and reconciliation for enrichment reuse."""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass
from io import BytesIO
from typing import Any, Protocol

import pyarrow.parquet as pq

from travel_intelligence.ingestion.bronze_writer import ObjectStore
from travel_intelligence.sentiment.reuse import (
    AspectAggregate,
    BronzeReview,
    EnrichmentRun,
    Exclusion,
    LegacyAspectSegment,
    LegacySentiment,
    ReasonCode,
    TaxonomyArtifact,
    aggregate_aspects,
    bronze_review,
    match_legacy_predictions,
    select_generation,
    validate_preprocessing,
)

SILVER_TABLES = frozenset(
    {"review_sentiment", "review_aspect_sentiment", "review_enrichment_run"}
)


class SnapshotConsistencyError(RuntimeError):
    """Raised when an explicitly requested immutable input cannot be proven."""


class ReadOnlyQuery(Protocol):
    def fetch_all(
        self, sql: str, parameters: Sequence[Any] = ()
    ) -> list[dict[str, Any]]: ...


@dataclass(frozen=True)
class IcebergSnapshotPin:
    table: str
    snapshot_id: int


@dataclass(frozen=True)
class BronzeObjectPin:
    manifest_key: str
    manifest_sha256: str
    parquet_key: str
    parquet_sha256: str


@dataclass(frozen=True)
class SnapshotVerification:
    reference: str
    snapshot_or_hash: str
    queryable: bool


@dataclass(frozen=True)
class ReconciliationCounts:
    bronze_reviews: int
    matched_reviews: int
    unmatched_reviews: int
    ambiguous_reviews: int
    eligible_committed_runs: int
    excluded_noncommitted_predictions: int
    selected_predictions: int
    aspect_segments: int
    review_aspect_winners: int
    confidence_failures: int
    taxonomy_failures: int
    preprocessing_failures: int


@dataclass(frozen=True)
class ReconciliationReport:
    counts: ReconciliationCounts
    snapshot_verification: tuple[SnapshotVerification, ...]
    exclusions_by_reason: Mapping[str, int]
    discrepancies: tuple[str, ...]
    blocked_for_publication: bool
    result_fingerprint: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _sha256(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _validate_table(table: str) -> None:
    if table not in SILVER_TABLES:
        raise ValueError("Silver table is not allowlisted for enrichment reuse")


class TrinoSnapshotReader:
    """Retired Silver v1 database adapter."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise RuntimeError("RETIRED: Silver v1 prediction reads are disabled")


class BronzeSnapshotReader:
    """Read explicitly hash-pinned immutable Bronze manifests and Parquet."""

    def __init__(
        self,
        store: ObjectStore,
        *,
        allowed_sources: Iterable[str] = ("tripadvisor",),
    ) -> None:
        self.store = store
        self.allowed_sources = frozenset(allowed_sources)
        if not self.allowed_sources:
            raise ValueError("at least one allowed Bronze source is required")

    def _load(self, pin: BronzeObjectPin) -> tuple[dict[str, Any], bytes]:
        manifest_bytes = self.store.get(pin.manifest_key)
        parquet_bytes = self.store.get(pin.parquet_key)
        if manifest_bytes is None or parquet_bytes is None:
            raise SnapshotConsistencyError(
                f"pinned Bronze object is unavailable: {pin.manifest_key}"
            )
        if _sha256(manifest_bytes) != pin.manifest_sha256:
            raise SnapshotConsistencyError("Bronze manifest hash mismatch")
        if _sha256(parquet_bytes) != pin.parquet_sha256:
            raise SnapshotConsistencyError("Bronze Parquet hash mismatch")
        manifest = json.loads(manifest_bytes)
        if (
            manifest.get("status") != "success"
            or manifest.get("contract_version") != "bronze-contract-v2"
            or manifest.get("schema_version") != "bronze-v2"
            or manifest.get("source_id") not in self.allowed_sources
            or manifest.get("parquet_key") != pin.parquet_key
        ):
            raise SnapshotConsistencyError("Bronze manifest is ineligible")
        return manifest, parquet_bytes

    def verify(
        self, pins: Iterable[BronzeObjectPin]
    ) -> tuple[SnapshotVerification, ...]:
        results: list[SnapshotVerification] = []
        for pin in sorted(pins, key=lambda item: item.manifest_key):
            self._load(pin)
            results.extend(
                (
                    SnapshotVerification(pin.manifest_key, pin.manifest_sha256, True),
                    SnapshotVerification(pin.parquet_key, pin.parquet_sha256, True),
                )
            )
        if not results:
            raise SnapshotConsistencyError("at least one Bronze object pin is required")
        return tuple(results)

    def reviews(self, pins: Iterable[BronzeObjectPin]) -> Iterator[BronzeReview]:
        pin_items = tuple(sorted(pins, key=lambda item: item.manifest_key))
        if not pin_items:
            raise SnapshotConsistencyError("at least one Bronze object pin is required")
        for pin in pin_items:
            manifest, parquet_bytes = self._load(pin)
            parquet = pq.ParquetFile(BytesIO(parquet_bytes))
            observed_rows = 0
            observed_reviews = 0
            for batch in parquet.iter_batches(
                columns=(
                    "source_id",
                    "batch_id",
                    "source_row_index",
                    "payload_json",
                ),
                batch_size=512,
            ):
                for raw in batch.to_pylist():
                    observed_rows += 1
                    payload = json.loads(raw["payload_json"])
                    nested = payload.get("reviews", [])
                    if not isinstance(nested, list):
                        raise SnapshotConsistencyError(
                            "Bronze reviews payload is not a list"
                        )
                    for ordinal, value in enumerate(nested):
                        if not isinstance(value, Mapping):
                            raise SnapshotConsistencyError(
                                "Bronze review payload is not an object"
                            )
                        text = value.get("detail_review")
                        if not isinstance(text, str) or not text.strip():
                            raise SnapshotConsistencyError(
                                "Bronze review text is missing"
                            )
                        observed_reviews += 1
                        yield bronze_review(
                            str(raw["source_id"]),
                            str(raw["batch_id"]),
                            int(raw["source_row_index"]),
                            ordinal,
                            text,
                        )
            if observed_rows != int(manifest["row_count"]):
                raise SnapshotConsistencyError("Bronze row count mismatch")
            if observed_reviews != int(manifest["nested_review_count"]):
                raise SnapshotConsistencyError("Bronze review count mismatch")

    def records(self, pins: Iterable[BronzeObjectPin]) -> Iterator[dict[str, Any]]:
        """Yield complete Bronze rows after the same hash/manifest checks.

        This is still an immutable, read-only stream; callers must not infer an
        object identity from a key that was not explicitly pinned.
        """
        for pin in sorted(pins, key=lambda item: item.manifest_key):
            manifest, parquet_bytes = self._load(pin)
            parquet = pq.ParquetFile(BytesIO(parquet_bytes))
            observed_rows = 0
            observed_indices: set[int] = set()
            observed_hashes: list[str] = []
            for batch in parquet.iter_batches(batch_size=512):
                for row in batch.to_pylist():
                    observed_rows += 1
                    if (
                        row.get("source_id") != manifest["source_id"]
                        or row.get("batch_id") != manifest["batch_id"]
                    ):
                        raise SnapshotConsistencyError(
                            "Bronze row source/batch identity mismatch"
                        )
                    index = row.get("source_row_index")
                    if (
                        isinstance(index, bool)
                        or not isinstance(index, int)
                        or index < 0
                        or index in observed_indices
                    ):
                        raise SnapshotConsistencyError(
                            "Bronze source_row_index is invalid or duplicated"
                        )
                    observed_indices.add(index)
                    observed_hashes.append(str(row.get("payload_hash") or ""))
                    yield {
                        **row,
                        "bronze_object_uri": f"s3://{pin.parquet_key}",
                        "bronze_object_sha256": pin.parquet_sha256,
                        "manifest_key": pin.manifest_key,
                    }
            if observed_rows != int(manifest["row_count"]):
                raise SnapshotConsistencyError("Bronze row count mismatch")
            if observed_hashes != list(manifest.get("payload_hashes") or ()):
                raise SnapshotConsistencyError("Bronze payload hash list mismatch")


def reconcile_reuse(
    *,
    bronze_reviews: Iterable[BronzeReview],
    sentiments: Iterable[LegacySentiment],
    aspects: Iterable[LegacyAspectSegment],
    runs: Iterable[EnrichmentRun],
    taxonomy: TaxonomyArtifact,
    expected_taxonomy_fingerprint: str,
    current_config_fingerprint: str,
    code_commit: str,
    code_artifacts: Mapping[str, str],
    snapshot_verification: Iterable[SnapshotVerification] = (),
) -> ReconciliationReport:
    """Run Phase 1 end-to-end without materializing a Silver v2 output."""
    bronze = tuple(bronze_reviews)
    sentiment_rows = tuple(sentiments)
    aspect_rows = tuple(aspects)
    run_rows = tuple(runs)
    matches = match_legacy_predictions(bronze, sentiment_rows)
    selections = tuple(select_generation(item, run_rows) for item in matches)
    aspects_by_parent: dict[str, list[LegacyAspectSegment]] = defaultdict(list)
    for item in aspect_rows:
        aspects_by_parent[item.review_sentiment_id].append(item)
    exclusions: list[Exclusion] = []
    aggregates: list[AspectAggregate] = []
    preprocessing_failures = 0
    for selection in selections:
        exclusions.extend(selection.exclusions)
        if selection.selected is None:
            continue
        preprocessing = validate_preprocessing(
            subject_id=selection.selected.review_id,
            legacy_config_fingerprint=selection.selected.config_fingerprint,
            current_config_fingerprint=current_config_fingerprint,
            code_commit=code_commit,
            artifacts=code_artifacts,
        )
        exclusions.extend(preprocessing.exclusions)
        preprocessing_failures += int(not preprocessing.compatible)
        result = aggregate_aspects(
            selection,
            aspects_by_parent.get(selection.selected.review_sentiment_id, ()),
            taxonomy,
            expected_taxonomy_fingerprint=expected_taxonomy_fingerprint,
        )
        exclusions.extend(result.exclusions)
        aggregates.extend(result.aggregates)
    unique_exclusions = {item.evidence_id: item for item in exclusions}
    reason_counts = Counter(
        item.reason_code.value for item in unique_exclusions.values()
    )
    matched = sum(bool(item.candidates) for item in matches)
    ambiguous = sum(
        ReasonCode.BRONZE_IDENTITY_AMBIGUOUS in {e.reason_code for e in item.exclusions}
        or ReasonCode.PREDICTION_DUPLICATE in {e.reason_code for e in item.exclusions}
        for item in matches
    )
    noncommitted_run_ids = {
        item.processing_run_id for item in run_rows if item.status != "committed"
    }
    eligible_run_ids = {
        item.processing_run_id
        for item in run_rows
        if item.status == "committed"
        and item.expected_review_count == item.actual_review_count
        and item.expected_aspect_count == item.actual_aspect_count
        and item.review_snapshot_id
        and item.aspect_snapshot_id
        and item.started_at
        and item.finished_at
    }
    discrepancies: list[str] = []
    selected_count = sum(item.selected is not None for item in selections)
    unselected_count = sum(item.selected is None for item in selections)
    if selected_count + unselected_count != len(bronze):
        discrepancies.append("selection_partition_mismatch")
    ledger_run_ids = {item.processing_run_id for item in run_rows}
    if any(item.processing_run_id not in ledger_run_ids for item in sentiment_rows):
        discrepancies.append("sentiment_without_run_ledger")
    counts = ReconciliationCounts(
        bronze_reviews=len(bronze),
        matched_reviews=matched,
        unmatched_reviews=len(bronze) - matched - ambiguous,
        ambiguous_reviews=ambiguous,
        eligible_committed_runs=len(eligible_run_ids),
        excluded_noncommitted_predictions=sum(
            item.processing_run_id in noncommitted_run_ids for item in sentiment_rows
        ),
        selected_predictions=selected_count,
        aspect_segments=len(aspect_rows),
        review_aspect_winners=len(aggregates),
        confidence_failures=reason_counts[ReasonCode.INVALID_CONFIDENCE.value],
        taxonomy_failures=sum(
            reason_counts[code.value]
            for code in (
                ReasonCode.TAXONOMY_ARTIFACT_INVALID,
                ReasonCode.TAXONOMY_UNMAPPED,
                ReasonCode.TAXONOMY_AMBIGUOUS,
            )
        ),
        preprocessing_failures=preprocessing_failures,
    )
    payload = {
        "counts": asdict(counts),
        "exclusions_by_reason": dict(sorted(reason_counts.items())),
        "discrepancies": sorted(discrepancies),
    }
    fingerprint = (
        "sha256:"
        + hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
    )
    return ReconciliationReport(
        counts,
        tuple(snapshot_verification),
        dict(sorted(reason_counts.items())),
        tuple(sorted(discrepancies)),
        not taxonomy.approved_for_publication or bool(discrepancies),
        fingerprint,
    )


__all__ = [
    "BronzeObjectPin",
    "BronzeSnapshotReader",
    "IcebergSnapshotPin",
    "ReadOnlyQuery",
    "ReconciliationCounts",
    "ReconciliationReport",
    "SnapshotConsistencyError",
    "SnapshotVerification",
    "TrinoSnapshotReader",
    "reconcile_reuse",
]
