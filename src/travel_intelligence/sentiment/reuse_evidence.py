"""Deterministic immutable Parquet plans for enrichment reuse evidence."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from io import BytesIO
from typing import Any, Mapping, Protocol, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from travel_intelligence.sentiment.reuse_config import (
    canonical_rows_payload_hash,
    sha256_fingerprint,
)


class EvidenceWriteError(RuntimeError):
    pass


class ImmutableEvidenceStore(Protocol):
    def get(self, key: str) -> bytes | None: ...
    def put(self, key: str, data: bytes, content_type: str) -> None: ...


@dataclass(frozen=True)
class EvidenceObjectPlan:
    dataset: str
    object_key: str
    row_count: int
    logical_key: tuple[str, ...]
    payload_hash: str
    object_sha256: str
    parquet_bytes: bytes


@dataclass(frozen=True)
class EvidencePlan:
    contract_version: str
    reuse_build_id: str
    input_lineage: Mapping[str, Any]
    objects: tuple[EvidenceObjectPlan, ...]
    manifest_hash: str


@dataclass(frozen=True)
class EvidenceWriteAuthorization:
    allow_evidence_writes: bool = False


TYPE_MAP = {
    "string": pa.string(),
    "int64": pa.int64(),
    "float64": pa.float64(),
    "boolean": pa.bool_(),
    "timestamp_us": pa.timestamp("us", tz="UTC"),
}
FORBIDDEN_TEXT = {"review_text", "segment_text", "detail_review", "raw_text"}


def _schema(columns: Mapping[str, str]) -> pa.Schema:
    fields = []
    for name, notation in columns.items():
        nullable = notation.endswith("?")
        kind = notation[:-1]
        if kind not in TYPE_MAP:
            raise EvidenceWriteError(f"unsupported evidence type: {notation}")
        fields.append(pa.field(name, TYPE_MAP[kind], nullable=nullable))
    return pa.schema(fields)


def _parquet(rows: Sequence[Mapping[str, Any]], schema: pa.Schema) -> bytes:
    ordered = [{field.name: row.get(field.name) for field in schema} for row in rows]
    table = pa.Table.from_pylist(ordered, schema=schema)
    output = BytesIO()
    pq.write_table(
        table,
        output,
        compression="zstd",
        use_dictionary=False,
        write_statistics=True,
        data_page_version="1.0",
    )
    return output.getvalue()


def _canonical_row(row: Mapping[str, Any]) -> dict[str, Any]:
    result = {}
    for key, value in row.items():
        if isinstance(value, datetime):
            if value.tzinfo is None or value.utcoffset() is None:
                raise EvidenceWriteError("evidence timestamp must be UTC-aware")
            value = value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        result[key] = value
    return result


def plan_evidence(
    *,
    reuse_build_id: str,
    datasets: Mapping[str, Sequence[Mapping[str, Any]]],
    contract: Mapping[str, Any],
    input_lineage: Mapping[str, Any],
) -> EvidencePlan:
    if re.fullmatch(r"sha256:[0-9a-f]{64}", reuse_build_id) is None:
        raise EvidenceWriteError("reuse build identity must be a SHA-256 fingerprint")
    definitions = contract["datasets"]
    if set(datasets) != set(definitions):
        raise EvidenceWriteError("evidence dataset set is incomplete")
    plans = []
    for ordinal, name in enumerate(sorted(definitions)):
        definition = definitions[name]
        rows = [dict(row) for row in datasets[name]]
        columns = definition["columns"]
        if any(FORBIDDEN_TEXT.intersection(row) for row in rows):
            raise EvidenceWriteError("raw review or segment text is forbidden")
        if any(set(row) != set(columns) for row in rows):
            raise EvidenceWriteError(f"evidence schema mismatch for {name}")
        logical_key = tuple(definition["logical_key"])
        ordered = sorted(
            rows, key=lambda row: tuple(str(row[key]) for key in logical_key)
        )
        payload_hash = canonical_rows_payload_hash(
            [_canonical_row(row) for row in ordered], list(logical_key)
        )
        parquet_bytes = _parquet(ordered, _schema(columns))
        object_hash = "sha256:" + hashlib.sha256(parquet_bytes).hexdigest()
        suffix = payload_hash.removeprefix("sha256:")
        key = (
            "evidence/tripadvisor/enrichment_reuse/"
            f"contract_version={contract['contract_version']}/"
            f"reuse_build_id={reuse_build_id}/dataset={name}/"
            f"part-{ordinal:05d}-{suffix}.parquet"
        )
        plans.append(
            EvidenceObjectPlan(
                name,
                key,
                len(ordered),
                logical_key,
                payload_hash,
                object_hash,
                parquet_bytes,
            )
        )
    manifest_payload = {
        "contract_version": contract["contract_version"],
        "reuse_build_id": reuse_build_id,
        "input_lineage": input_lineage,
        "objects": [
            {
                "dataset": item.dataset,
                "object_key": item.object_key,
                "row_count": item.row_count,
                "logical_key": list(item.logical_key),
                "payload_hash": item.payload_hash,
                "object_sha256": item.object_sha256,
            }
            for item in plans
        ],
    }
    return EvidencePlan(
        contract["contract_version"],
        reuse_build_id,
        input_lineage,
        tuple(plans),
        sha256_fingerprint(manifest_payload),
    )


def write_evidence(
    plan: EvidencePlan,
    store: ImmutableEvidenceStore,
    *,
    authorization: EvidenceWriteAuthorization = EvidenceWriteAuthorization(),
) -> tuple[str, ...]:
    if not authorization.allow_evidence_writes:
        raise EvidenceWriteError("evidence writes require explicit authorization")
    written = []
    for item in plan.objects:
        existing = store.get(item.object_key)
        if existing is not None:
            existing_hash = "sha256:" + hashlib.sha256(existing).hexdigest()
            if existing_hash != item.object_sha256:
                raise EvidenceWriteError("immutable evidence object collision")
        else:
            store.put(
                item.object_key, item.parquet_bytes, "application/vnd.apache.parquet"
            )
        written.append(item.object_key)
    return tuple(written)


def referenced_evidence_keys(plan: EvidencePlan) -> frozenset[str]:
    """Keys protected from cleanup while their manifest remains referenced."""
    return frozenset(item.object_key for item in plan.objects)


def evidence_rows_from_assembly(
    assembly: Any,
    *,
    taxonomy_mapping: Mapping[str, str],
    generation_finished_at: Mapping[str, datetime],
    execution_manifest_timestamp_utc: datetime,
) -> Mapping[str, tuple[Mapping[str, Any], ...]]:
    """Project Phase 3A results into the approved minimized evidence schemas."""
    if (
        execution_manifest_timestamp_utc.tzinfo is None
        or execution_manifest_timestamp_utc.utcoffset() is None
    ):
        raise EvidenceWriteError("evidence observation time must be UTC-aware")
    observed_at_utc = execution_manifest_timestamp_utc.astimezone(timezone.utc)
    winners = {
        row["legacy_aspect_sentiment_id"]
        for row in assembly.rows.tables["review_aspect_sentiment"]
    }
    candidates = []
    for selection in assembly.selected_generations:
        selected = selection.selected
        if selected is None:
            continue
        identity = selection.review.identity
        candidates.append(
            {
                "reuse_build_id": assembly.input_build_id,
                "review_id": selected.review_id,
                "source_id": selected.source_id,
                "batch_id": selected.batch_id,
                "source_row_index": selected.source_row_index,
                "source_record_sk": selected.source_record_sk,
                "review_ordinal": identity.review_ordinal,
                "review_text_hash": selected.review_text_hash,
                "legacy_review_sentiment_id": selected.review_sentiment_id,
                "processing_run_id": selected.processing_run_id,
                "source_release_id": selected.source_release_id,
                "generation_finished_at_utc": generation_finished_at.get(
                    selected.processing_run_id
                ),
                "sentiment_label": selected.sentiment_label,
                "confidence": selected.confidence,
                "model_id": selected.model_id,
                "model_fingerprint": selected.model_fingerprint,
                "config_fingerprint": selected.config_fingerprint,
                "match_status": "exact_identity_and_text_hash",
                "reuse_status": "selected",
            }
        )
    segments = tuple(
        {
            "reuse_build_id": assembly.input_build_id,
            "review_id": segment.review_id,
            "source_record_sk": segment.source_record_sk,
            "legacy_review_sentiment_id": segment.review_sentiment_id,
            "legacy_aspect_sentiment_id": segment.aspect_sentiment_id,
            "processing_run_id": segment.processing_run_id,
            "segment_ordinal": segment.segment_ordinal,
            "segment_text_hash": segment.segment_text_hash,
            "original_aspect_label": segment.aspect,
            "mapped_aspect_label": taxonomy_mapping.get(segment.aspect),
            "sentiment_label": segment.sentiment_label,
            "confidence": segment.confidence,
            "model_id": segment.model_id,
            "model_fingerprint": segment.model_fingerprint,
            "config_fingerprint": segment.config_fingerprint,
            "selected_for_review_aspect": segment.aspect_sentiment_id in winners,
        }
        for segment in assembly.preserved_segments
    )
    exclusions = tuple(
        {
            "reuse_build_id": assembly.input_build_id,
            "evidence_id": item.evidence_id,
            "subject_id": item.subject_id,
            "validation_stage": item.stage,
            "reason_code": item.reason_code.value,
            "evidence_json": json.dumps(
                dict(item.evidence),
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ),
            "is_blocking": item.is_blocking,
            "observed_at_utc": observed_at_utc,
        }
        for item in assembly.exclusions
    )
    return {
        "reuse_candidates": tuple(candidates),
        "aspect_segments": segments,
        "exclusions": exclusions,
    }


__all__ = [
    "EvidenceObjectPlan",
    "EvidencePlan",
    "EvidenceWriteAuthorization",
    "EvidenceWriteError",
    "ImmutableEvidenceStore",
    "plan_evidence",
    "referenced_evidence_keys",
    "evidence_rows_from_assembly",
    "write_evidence",
]
