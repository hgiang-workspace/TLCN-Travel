"""Read-only assembly of pinned TripAdvisor inputs for the Silver v2 planner."""
# ruff: noqa: E501

from __future__ import annotations

import json
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Iterable, Mapping

from travel_intelligence.sentiment.reuse import (
    AspectAggregationResult,
    Exclusion,
    GenerationSelection,
    LegacyAspectSegment,
    aggregate_aspects,
    bronze_review,
    match_legacy_predictions,
    select_generation,
    validate_preprocessing,
)
from travel_intelligence.sentiment.reuse_config import (
    load_taxonomy_approval,
    reuse_build_fingerprint,
    sha256_fingerprint,
)
from travel_intelligence.sentiment.reuse_read import (
    BronzeObjectPin,
    BronzeSnapshotReader,
    IcebergSnapshotPin,
    SnapshotConsistencyError,
    TrinoSnapshotReader,
)
from travel_intelligence.silver.tripadvisor_v2 import (
    PreparedSilverRows,
    native_build_id,
    TripAdvisorBronzeRecord,
    build_scd2_versions,
    prepare_tripadvisor_rows,
    validate_candidate_rows,
)

REQUIRED_SNAPSHOTS = {
    "review_sentiment",
    "review_aspect_sentiment",
    "review_enrichment_run",
}


@dataclass(frozen=True)
class TripAdvisorSilverV2BuildInput:
    bronze_pins: tuple[BronzeObjectPin, ...]
    snapshot_pins: tuple[IcebergSnapshotPin, ...]
    taxonomy_path: str
    approval_path: str
    current_config_fingerprint: str
    code_commit: str
    code_artifacts: Mapping[str, str]
    reuse_identity_inputs: Mapping[str, Any]


@dataclass(frozen=True)
class AssemblyResult:
    rows: PreparedSilverRows
    input_build_id: str
    counts: Mapping[str, int]
    exclusions_by_reason: Mapping[str, int]
    bronze_records: int
    bronze_reviews: int
    selected_reviews: int
    aspect_segments: int
    review_aspect_winners: int
    selected_generations: tuple[GenerationSelection, ...]
    preserved_segments: tuple[LegacyAspectSegment, ...]
    exclusions: tuple[Exclusion, ...]


def _parse_utc(value: Any) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise SnapshotConsistencyError("Bronze ingested_at is timezone-naive")
        return value
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise SnapshotConsistencyError("Bronze ingested_at is timezone-naive")
        return parsed
    raise SnapshotConsistencyError("Bronze ingested_at is missing")


def _merge(parts: Iterable[PreparedSilverRows]) -> PreparedSilverRows:
    tables: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for part in parts:
        for table, values in part.tables.items():
            tables[table].extend(values)
    merged = {name: tuple(values) for name, values in tables.items()}
    merged["source_place"] = build_scd2_versions(merged["source_place"])
    result = PreparedSilverRows(merged)
    validate_candidate_rows(result)
    return result


class TripAdvisorSilverV2BuildAssembler:
    """Coordinates existing G1–G4 rules; it never writes a candidate."""

    def __init__(
        self, bronze: BronzeSnapshotReader, silver: TrinoSnapshotReader | None = None
    ) -> None:
        self.bronze = bronze
        self.silver = silver

    def assemble(self, build: TripAdvisorSilverV2BuildInput) -> AssemblyResult:
        if self.silver is None:
            raise SnapshotConsistencyError(
                "Enrichment reuse requires its explicit reader"
            )
        if not build.bronze_pins:
            raise SnapshotConsistencyError("explicit Bronze pins are required")
        snapshots = {pin.table: pin for pin in build.snapshot_pins}
        if set(snapshots) != REQUIRED_SNAPSHOTS or len(snapshots) != len(
            build.snapshot_pins
        ):
            raise SnapshotConsistencyError(
                "exactly three unique snapshot pins are required"
            )
        taxonomy = load_taxonomy_approval(
            build.taxonomy_path, build.approval_path, source_id="tripadvisor"
        )
        self.bronze.verify(build.bronze_pins)
        for pin in snapshots.values():
            self.silver.verify(pin)
        sentiments = tuple(self.silver.sentiments(snapshots["review_sentiment"]))
        segments = tuple(self.silver.aspects(snapshots["review_aspect_sentiment"]))
        runs = tuple(self.silver.runs(snapshots["review_enrichment_run"]))
        raw_rows = tuple(self.bronze.records(build.bronze_pins))
        reviews = []
        raw_by_source: dict[tuple[str, int], dict[str, Any]] = {}
        for raw in raw_rows:
            payload = json.loads(str(raw["payload_json"]))
            raw["payload"] = payload
            key_prefix = (str(raw["batch_id"]), int(raw["source_row_index"]))
            if key_prefix in raw_by_source:
                raise SnapshotConsistencyError(
                    "duplicate Bronze source occurrence identity"
                )
            raw_by_source[key_prefix] = raw
            nested = payload.get("reviews", [])
            if not isinstance(nested, list):
                raise SnapshotConsistencyError("Bronze reviews payload is not a list")
            for ordinal, item in enumerate(nested):
                if not isinstance(item, Mapping) or not isinstance(
                    item.get("detail_review"), str
                ):
                    raise SnapshotConsistencyError("Bronze review text is missing")
                reviews.append(
                    bronze_review(
                        "tripadvisor",
                        key_prefix[0],
                        key_prefix[1],
                        ordinal,
                        item["detail_review"],
                    )
                )
        matches = match_legacy_predictions(reviews, sentiments)
        selections = [select_generation(match, runs) for match in matches]
        by_prediction: dict[str, list[Any]] = defaultdict(list)
        for segment in segments:
            by_prediction[segment.review_sentiment_id].append(segment)
        aggregations: dict[tuple[str, int, int], AspectAggregationResult] = {}
        selection_by_key: dict[tuple[str, int, int], GenerationSelection] = {}
        exclusions = []
        for selection in selections:
            exclusions.extend(selection.exclusions)
            if selection.selected is None:
                continue
            preprocessing = validate_preprocessing(
                subject_id=selection.selected.review_id,
                legacy_config_fingerprint=selection.selected.config_fingerprint,
                current_config_fingerprint=build.current_config_fingerprint,
                code_commit=build.code_commit,
                artifacts=build.code_artifacts,
            )
            exclusions.extend(preprocessing.exclusions)
            if not preprocessing.compatible:
                continue
            aggregate = aggregate_aspects(
                selection,
                by_prediction[selection.selected.review_sentiment_id],
                taxonomy.artifact,
                expected_taxonomy_fingerprint=taxonomy.artifact.declared_fingerprint,
            )
            exclusions.extend(aggregate.exclusions)
            key = (
                selection.review.identity.batch_id,
                selection.review.identity.source_row_index,
                selection.review.identity.review_ordinal,
            )
            selection_by_key[key] = selection
            aggregations[key] = aggregate
        identity_inputs = dict(build.reuse_identity_inputs)
        identity_inputs.update(
            {
                "bronze_objects": [
                    {"key": key, "sha256": digest}
                    for key, digest in sorted(
                        (
                            (key, digest)
                            for pin in build.bronze_pins
                            for key, digest in (
                                (pin.manifest_key, pin.manifest_sha256),
                                (pin.parquet_key, pin.parquet_sha256),
                            )
                        ),
                        key=lambda item: item[0],
                    )
                ],
                "iceberg_snapshots": {
                    pin.table: pin.snapshot_id
                    for pin in sorted(build.snapshot_pins, key=lambda item: item.table)
                },
                "taxonomy_artifact_fingerprint": taxonomy.artifact_fingerprint,
                "taxonomy_mapping_fingerprint": taxonomy.mapping_fingerprint,
                "preprocessing_code_commit": build.code_commit,
            }
        )
        if identity_inputs.get("legacy_config_fingerprint") != (
            build.current_config_fingerprint
        ):
            raise SnapshotConsistencyError(
                "reuse identity config fingerprint is inconsistent"
            )
        input_build_id = reuse_build_fingerprint(identity_inputs)
        prepared = []
        for (batch_id, source_index), raw in sorted(raw_by_source.items()):
            per_selection = {
                ordinal: selection
                for (b, i, ordinal), selection in selection_by_key.items()
                if (b, i) == (batch_id, source_index)
            }
            per_aggregation = {
                ordinal: aggregation
                for (b, i, ordinal), aggregation in aggregations.items()
                if (b, i) == (batch_id, source_index)
            }
            record = TripAdvisorBronzeRecord(
                batch_id,
                source_index,
                str(raw["bronze_object_uri"]),
                str(raw["bronze_object_sha256"]),
                str(raw["payload_hash"]),
                raw["payload"],
                _parse_utc(raw["ingested_at"]),
                raw.get("source_record_id"),
                raw.get("source_uri"),
            )
            prepared.append(
                prepare_tripadvisor_rows(
                    record,
                    per_selection,
                    per_aggregation,
                    build_id=input_build_id,
                    taxonomy_version=taxonomy.artifact.version,
                    taxonomy_mapping_fingerprint=taxonomy.mapping_fingerprint,
                )
            )
        rows = _merge(prepared)
        unique_exclusions = {item.evidence_id: item for item in exclusions}
        reason_counts = Counter(
            item.reason_code.value for item in unique_exclusions.values()
        )
        selected_generations = tuple(
            sorted(selection_by_key.values(), key=lambda item: item.review.identity)
        )
        preserved_segments = tuple(
            sorted(
                segments,
                key=lambda item: (
                    item.review_id,
                    item.aspect,
                    item.segment_text_hash,
                    item.segment_ordinal,
                    item.aspect_sentiment_id,
                ),
            )
        )
        return AssemblyResult(
            rows,
            input_build_id,
            {name: len(value) for name, value in rows.tables.items()},
            dict(sorted(reason_counts.items())),
            len(raw_rows),
            len(reviews),
            len(rows.tables["review"]),
            len(segments),
            len(rows.tables["review_aspect_sentiment"]),
            selected_generations,
            preserved_segments,
            tuple(unique_exclusions[key] for key in sorted(unique_exclusions)),
        )

    def assemble_bronze_only(
        self,
        bronze_pins: tuple[BronzeObjectPin, ...],
    ) -> tuple[PreparedSilverRows, str]:
        """Normalize pinned Bronze records without requiring enrichment."""

        if not bronze_pins:
            raise SnapshotConsistencyError("TripAdvisor Bronze input is missing")

        pins = tuple(sorted(bronze_pins, key=lambda p: p.manifest_key))

        if len({p.manifest_key for p in pins}) != len(pins):
            raise SnapshotConsistencyError("Duplicate Bronze manifest pins")

        self.bronze.verify(pins)

        build_id = native_build_id(pins)

        prepared = []
        seen = set()

        for raw in self.bronze.records(pins):
            identity = (
                str(raw["batch_id"]),
                int(raw["source_row_index"]),
            )

            if identity in seen:
                raise SnapshotConsistencyError("Duplicate Bronze source occurrence")

            seen.add(identity)

            if raw["source_id"] != "tripadvisor":
                raise SnapshotConsistencyError("Unexpected Bronze source")

            record = TripAdvisorBronzeRecord(
                batch_id=identity[0],
                source_row_index=identity[1],
                bronze_object_uri=str(raw["bronze_object_uri"]),
                bronze_object_sha256=str(raw["bronze_object_sha256"]),
                payload_hash=str(raw["payload_hash"]),
                payload=json.loads(raw["payload_json"]),
                ingested_at_utc=_parse_utc(raw["ingested_at"]),
                source_record_id=raw.get("source_record_id"),
                source_uri=raw.get("source_uri"),
            )

            prepared.append(
                prepare_tripadvisor_rows(
                    record,
                    selections={},
                    aggregations={},
                    build_id=build_id,
                    taxonomy_version="",
                    taxonomy_mapping_fingerprint="",
                )
            )

        if not prepared:
            raise SnapshotConsistencyError("No TripAdvisor Bronze records found")

        return _merge(prepared), build_id


__all__ = [
    "AssemblyResult",
    "TripAdvisorSilverV2BuildAssembler",
    "TripAdvisorSilverV2BuildInput",
]
