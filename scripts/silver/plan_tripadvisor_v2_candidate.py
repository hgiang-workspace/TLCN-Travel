#!/usr/bin/env python3
"""Build the Phase 3E execution manifest entirely in memory; never write data."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from minio import Minio

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.common.configuration import (
    default_config_paths,
    load_validated,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.sentiment.reuse import (
    PREPROCESSING_PROVENANCE,
    artifact_fingerprint,
)
from travel_intelligence.sentiment.reuse_config import (
    load_evidence_contract,
    load_reason_registry,
    load_taxonomy_approval,
)
from travel_intelligence.sentiment.reuse_evidence import (
    evidence_rows_from_assembly,
    plan_evidence,
)
from travel_intelligence.sentiment.reuse_read import (
    BronzeObjectPin,
    BronzeSnapshotReader,
    IcebergSnapshotPin,
    TrinoSnapshotReader,
)
from travel_intelligence.silver.candidate_writer import (
    plan_candidate,
    validate_candidate,
)
from travel_intelligence.silver.tripadvisor_v2 import (
    BronzeObjectPin as CandidateBronzePin,
)
from travel_intelligence.silver.tripadvisor_v2 import (
    SnapshotPin as CandidateSnapshotPin,
)
from travel_intelligence.silver.tripadvisor_v2 import build_candidate_manifest
from travel_intelligence.silver.tripadvisor_v2_read import (
    TripAdvisorSilverV2BuildAssembler,
    TripAdvisorSilverV2BuildInput,
)

TAXONOMY = "configs/enrichment/sentiment/taxonomy_mapping_v1.1.0.json"
APPROVAL = (
    "configs/enrichment/sentiment/approvals/"
    "tripadvisor_taxonomy_mapping_v1.1.0_approval.json"
)
EVIDENCE = "configs/enrichment/sentiment/reuse_evidence_contract_v1.json"
REASONS = "configs/enrichment/sentiment/reuse_reason_codes_v1.json"
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
EMPTY_SHA256 = "sha256:" + hashlib.sha256(b"").hexdigest()


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"required environment variable is missing: {name}")
    return value


def _hash(value: bytes) -> str:
    return "sha256:" + hashlib.sha256(value).hexdigest()


def _pins(store: MinioObjectStore, keys: list[str]) -> tuple[BronzeObjectPin, ...]:
    output = []
    for key in sorted(keys):
        manifest_bytes = store.get(key)
        if manifest_bytes is None:
            raise RuntimeError(f"Bronze manifest is missing: {key}")
        manifest = json.loads(manifest_bytes)
        parquet_key = str(manifest.get("parquet_key") or "")
        parquet_bytes = store.get(parquet_key)
        if parquet_bytes is None:
            raise RuntimeError(f"Bronze Parquet is missing: {parquet_key}")
        output.append(
            BronzeObjectPin(
                key,
                _hash(manifest_bytes),
                parquet_key,
                _hash(parquet_bytes),
            )
        )
    return tuple(output)


def _artifact_hashes(paths: list[Path]) -> dict[str, str]:
    normalized = {}
    for path in paths:
        resolved = path.resolve() if path.is_absolute() else REPOSITORY_ROOT / path
        key = str(resolved.relative_to(REPOSITORY_ROOT))
        normalized[key] = _hash(resolved.read_bytes())
    return dict(sorted(normalized.items()))


def _timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("execution manifest timestamp must be UTC-aware")
    return parsed


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest-key", action="append", required=True)
    parser.add_argument("--review-snapshot", type=int, required=True)
    parser.add_argument("--aspect-snapshot", type=int, required=True)
    parser.add_argument("--run-snapshot", type=int, required=True)
    parser.add_argument("--code-commit", required=True)
    parser.add_argument("--execution-manifest-timestamp", required=True)
    return parser.parse_args()


def prepare_execution_plan(
    args: argparse.Namespace, *, silver_reader_type=TrinoSnapshotReader
):

    client = Minio(
        os.getenv("MINIO_ENDPOINT", "127.0.0.1:9000"),
        access_key=_required("MINIO_ROOT_USER"),
        secret_key=_required("MINIO_ROOT_PASSWORD"),
        secure=False,
    )
    store = MinioObjectStore(client, os.getenv("MINIO_BUCKET", "travel-lakehouse"))
    bronze_pins = _pins(store, args.manifest_key)
    snapshots = (
        IcebergSnapshotPin("review_sentiment", args.review_snapshot),
        IcebergSnapshotPin("review_aspect_sentiment", args.aspect_snapshot),
        IcebergSnapshotPin("review_enrichment_run", args.run_snapshot),
    )
    database = TrinoDatabase(ApiSettings.from_env())
    silver = silver_reader_type(database)
    runs = tuple(silver.runs(snapshots[2]))
    model_ids = sorted({run.model_id for run in runs if run.status == "committed"})
    model_fingerprints = sorted(
        {run.model_fingerprint for run in runs if run.status == "committed"}
    )
    if len(model_ids) != 1:
        raise RuntimeError("committed runs do not have one model ID")

    paths = default_config_paths()
    _, pipeline_fp = load_validated("pipeline", paths["pipeline"])
    _, aspect_fp = load_validated("aspect_keywords", paths["aspect_keywords"])
    current_config_fp = hashlib.sha256(
        f"{pipeline_fp}|{aspect_fp}".encode()
    ).hexdigest()
    code_paths = [
        Path("src/travel_intelligence/sentiment/enrichment.py"),
        Path("src/travel_intelligence/sentiment/contracts.py"),
        Path("scripts/sentiment/tripadvisor_enrich.py"),
        paths["pipeline"],
        paths["aspect_keywords"],
        paths["visobert"],
    ]
    code_artifacts = _artifact_hashes(code_paths)
    reason_registry = load_reason_registry(REASONS)
    evidence_contract = load_evidence_contract(EVIDENCE)
    identity_inputs = {
        "contract_version": evidence_contract["contract_version"],
        "reason_registry_version": reason_registry["registry_version"],
        "model_id": model_ids[0],
        "model_fingerprint": model_fingerprints,
        "legacy_config_fingerprint": current_config_fp,
        "preprocessing_provenance": PREPROCESSING_PROVENANCE,
        "preprocessing_evidence_fingerprint": artifact_fingerprint(code_artifacts),
    }
    assembler = TripAdvisorSilverV2BuildAssembler(BronzeSnapshotReader(store), silver)
    assembly = assembler.assemble(
        TripAdvisorSilverV2BuildInput(
            bronze_pins,
            snapshots,
            TAXONOMY,
            APPROVAL,
            current_config_fp,
            args.code_commit,
            code_artifacts,
            identity_inputs,
        )
    )
    approval = load_taxonomy_approval(TAXONOMY, APPROVAL, source_id="tripadvisor")
    approval_record = json.loads(
        (REPOSITORY_ROOT / APPROVAL).read_text(encoding="utf-8")
    )
    candidate_bronze_pins = [
        CandidateBronzePin(
            f"s3://travel-lakehouse/{pin.parquet_key}", pin.parquet_sha256
        )
        for pin in bronze_pins
    ]
    candidate_snapshot_pins = [
        CandidateSnapshotPin(pin.table, str(pin.snapshot_id)) for pin in snapshots
    ]
    # Validate every candidate row, key, relationship, timestamp and SCD2
    # interval before evidence projection or any future evidence I/O.
    preliminary_candidate = build_candidate_manifest(
        assembly.rows,
        bronze_objects=candidate_bronze_pins,
        enrichment_snapshots=candidate_snapshot_pins,
        taxonomy_artifact_fingerprint=approval.artifact_fingerprint,
        taxonomy_mapping_fingerprint=approval.mapping_fingerprint,
        taxonomy_approval_record=approval_record,
        evidence_manifest_hash=EMPTY_SHA256,
    )
    validate_candidate(plan_candidate(assembly.rows, preliminary_candidate))
    generation_finished_at = {
        run.processing_run_id: run.finished_at for run in runs if run.finished_at
    }
    observed_at = _timestamp(args.execution_manifest_timestamp)
    datasets = evidence_rows_from_assembly(
        assembly,
        taxonomy_mapping={
            str(key): str(value) for key, value in approval.artifact.mappings.items()
        },
        generation_finished_at=generation_finished_at,
        execution_manifest_timestamp_utc=observed_at,
    )
    lineage = {
        "bronze_objects": [
            {"key": key, "sha256": digest}
            for key, digest in sorted(
                (
                    (key, digest)
                    for pin in bronze_pins
                    for key, digest in (
                        (pin.manifest_key, pin.manifest_sha256),
                        (pin.parquet_key, pin.parquet_sha256),
                    )
                ),
                key=lambda item: item[0],
            )
        ],
        "iceberg_snapshots": {pin.table: pin.snapshot_id for pin in snapshots},
        "taxonomy_artifact_fingerprint": approval.artifact_fingerprint,
        "taxonomy_mapping_fingerprint": approval.mapping_fingerprint,
        "execution_manifest_timestamp_utc": observed_at.astimezone(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z"),
    }
    evidence = plan_evidence(
        reuse_build_id=assembly.input_build_id,
        datasets=datasets,
        contract=evidence_contract,
        input_lineage=lineage,
    )
    candidate = build_candidate_manifest(
        assembly.rows,
        bronze_objects=candidate_bronze_pins,
        enrichment_snapshots=candidate_snapshot_pins,
        taxonomy_artifact_fingerprint=approval.artifact_fingerprint,
        taxonomy_mapping_fingerprint=approval.mapping_fingerprint,
        taxonomy_approval_record=approval_record,
        evidence_manifest_hash=evidence.manifest_hash,
    )
    validate_candidate(plan_candidate(assembly.rows, candidate))
    result = {
        "writes_authorized": False,
        "reuse_build_id": assembly.input_build_id,
        "evidence_manifest_hash": evidence.manifest_hash,
        "candidate_manifest_hash": candidate.manifest_hash,
        "counts": dict(assembly.counts),
        "reconciliation": {
            "bronze_records": assembly.bronze_records,
            "bronze_reviews": assembly.bronze_reviews,
            "selected_reviews": assembly.selected_reviews,
            "aspect_segments": assembly.aspect_segments,
            "review_aspect_winners": assembly.review_aspect_winners,
            "exclusions_by_reason": dict(assembly.exclusions_by_reason),
        },
        "evidence": {
            item.dataset: {
                "object_key": item.object_key,
                "row_count": item.row_count,
                "payload_hash": item.payload_hash,
                "object_sha256": item.object_sha256,
            }
            for item in evidence.objects
        },
        "tables": candidate.table_payloads,
    }
    return assembly, evidence, candidate, result


def main() -> None:
    raise RuntimeError(
        "RETIRED: legacy Silver/Gold execution is disabled; "
        "use native v2 and v2 builders"
    )
    *_, result = prepare_execution_plan(parse_args())
    print(json.dumps(result, ensure_ascii=False, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
