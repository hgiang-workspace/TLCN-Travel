"""Validation for Phase 3 prerequisite artifacts; no external writes."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from travel_intelligence.common.configuration import (
    ConfigurationError,
    default_config_paths,
    load_validated,
    resolve_config_path,
)
from travel_intelligence.sentiment.reuse import (
    ReasonCode,
    TaxonomyArtifact,
    taxonomy_artifact_fingerprint,
)

EXPECTED_ASPECTS = frozenset(
    {"ambiance", "cleanliness", "food", "location", "price", "service", "speed"}
)
SNAPSHOT_REASON_CODE = "SNAPSHOT_CONSISTENCY_FAILURE"
ALLOWED_SEVERITIES = frozenset({"blocking", "warning"})
ALLOWED_SCOPES = frozenset({"review", "segment", "review_or_segment", "build"})
EVIDENCE_DATASETS = frozenset({"reuse_candidates", "aspect_segments", "exclusions"})
REQUIRED_SNAPSHOTS = frozenset(
    {"review_sentiment", "review_aspect_sentiment", "review_enrichment_run"}
)
SHA256_PATTERN = re.compile(r"^sha256:[0-9a-f]{64}$")
APPROVED_TRIPADVISOR_TAXONOMY_ARTIFACT_FINGERPRINT = (
    "sha256:1cd9522440a574b2e94faa9491801db26c8890f0c5bf8634cc461b069c351cc2"
)
APPROVED_TRIPADVISOR_TAXONOMY_MAPPING_FINGERPRINT = (
    "sha256:77374a24e7f0a1f89300cc4d8178138d9be4f6a0f08f151d0e28f44665d38b16"
)


@dataclass(frozen=True)
class TaxonomyConfig:
    artifact: TaxonomyArtifact
    artifact_fingerprint: str
    mappings_array_fingerprint: str
    mapping_fingerprint: str
    approval_status: str


@dataclass(frozen=True)
class TaxonomyApproval:
    artifact: TaxonomyArtifact
    artifact_fingerprint: str
    mapping_fingerprint: str
    record_version: str
    artifact_path: str
    approval_scope: str
    approved_at_utc: str
    approving_authority: str


def canonical_json(value: Any) -> bytes:
    """Canonical JSON used by all three Phase 3 contracts."""
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def sha256_fingerprint(value: Any) -> str:
    return "sha256:" + hashlib.sha256(canonical_json(value)).hexdigest()


def mappings_array_fingerprint(rows: list[dict[str, Any]]) -> str:
    """Hash ordered mapping records, including rationale and evidence refs."""
    return sha256_fingerprint(rows)


def _heading_anchors(path: Path) -> set[str]:
    anchors = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.startswith("#"):
            continue
        heading = line.lstrip("#").strip().lower()
        heading = re.sub(r"[^\w\s-]", "", heading, flags=re.UNICODE)
        anchors.add(re.sub(r"\s", "-", heading))
    return anchors


def _validate_evidence_ref(reference: str) -> None:
    raw_path, separator, anchor = reference.partition("#")
    path = resolve_config_path(raw_path)
    if separator and anchor not in _heading_anchors(path):
        raise ConfigurationError(f"taxonomy evidence anchor is missing: {reference}")


def _load_json(path: str | Path) -> dict[str, Any]:
    resolved = resolve_config_path(path)
    try:
        value = json.loads(resolved.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigurationError(f"invalid JSON contract: {resolved}") from exc
    if not isinstance(value, dict):
        raise ConfigurationError("contract root must be an object")
    return value


def load_taxonomy_mapping(path: str | Path) -> TaxonomyConfig:
    value = _load_json(path)
    payload = value.get("canonical_payload")
    approval = value.get("approval")
    if not isinstance(payload, dict) or not isinstance(approval, dict):
        raise ConfigurationError("taxonomy payload and approval must be objects")
    if payload.get("target_taxonomy_version") != "1.1.0":
        raise ConfigurationError("target taxonomy must be v1.1.0")
    if payload.get("taxonomy_provenance") != "ASSIGNED_CURRENT_TAXONOMY":
        raise ConfigurationError("taxonomy provenance is invalid")
    if payload.get("historical_taxonomy_verified") is not False:
        raise ConfigurationError("historical taxonomy must remain unverified")
    rows = payload.get("mappings")
    if not isinstance(rows, list) or len(rows) != len(EXPECTED_ASPECTS):
        raise ConfigurationError("taxonomy must contain exactly seven mappings")
    mapping: dict[str, str] = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ConfigurationError("taxonomy mapping row must be an object")
        legacy = row.get("legacy_label")
        target = row.get("mapped_label")
        if (
            not isinstance(legacy, str)
            or not isinstance(target, str)
            or not isinstance(row.get("rationale"), str)
            or not row["rationale"]
            or not isinstance(row.get("evidence_refs"), list)
            or not row["evidence_refs"]
        ):
            raise ConfigurationError("taxonomy mapping evidence is incomplete")
        if legacy in mapping:
            raise ConfigurationError("duplicate legacy taxonomy label")
        if not all(isinstance(ref, str) and ref for ref in row["evidence_refs"]):
            raise ConfigurationError("taxonomy evidence reference is invalid")
        for reference in row["evidence_refs"]:
            _validate_evidence_ref(reference)
        mapping[legacy] = target
    if set(mapping) != EXPECTED_ASPECTS or set(mapping.values()) != EXPECTED_ASPECTS:
        raise ConfigurationError("taxonomy labels must map exactly one-to-one")
    if any(source != target for source, target in mapping.items()):
        raise ConfigurationError("only exact verified identity mappings are allowed")
    if set(payload.get("verified_legacy_labels", ())) != EXPECTED_ASPECTS:
        raise ConfigurationError("verified legacy labels are incomplete")
    target_config, target_fp = load_validated(
        "aspect_keywords", default_config_paths()["aspect_keywords"]
    )
    if (
        target_config.get("version") != "1.1.0"
        or set(target_config.get("aspects", {})) != EXPECTED_ASPECTS
    ):
        raise ConfigurationError("target taxonomy configuration is incompatible")
    if payload.get("target_taxonomy_config_fingerprint") != target_fp:
        raise ConfigurationError("target taxonomy config fingerprint mismatch")
    artifact_fp = sha256_fingerprint(payload)
    mappings_array_fp = mappings_array_fingerprint(rows)
    mapping_fp = taxonomy_artifact_fingerprint("1.1.0", mapping)
    if value.get("declared_artifact_fingerprint") != artifact_fp:
        raise ConfigurationError("taxonomy artifact fingerprint mismatch")
    if value.get("declared_mapping_fingerprint") != mapping_fp:
        raise ConfigurationError("taxonomy mapping fingerprint mismatch")
    if value.get("declared_mappings_array_fingerprint") != mappings_array_fp:
        raise ConfigurationError("taxonomy mappings-array fingerprint mismatch")
    status = approval.get("status")
    if status not in {"pending_explicit_approval", "approved", "rejected"}:
        raise ConfigurationError("taxonomy approval status is invalid")
    approved = status == "approved"
    if approved and (
        not approval.get("approved_by") or not approval.get("approved_at_utc")
    ):
        raise ConfigurationError("approved taxonomy requires approver and timestamp")
    return TaxonomyConfig(
        TaxonomyArtifact("1.1.0", mapping, mapping_fp, approved),
        artifact_fp,
        mappings_array_fp,
        mapping_fp,
        str(status),
    )


def load_taxonomy_approval(
    taxonomy_path: str | Path,
    approval_path: str | Path,
    *,
    source_id: str,
) -> TaxonomyApproval:
    """Bind a separate approval record to one immutable taxonomy payload."""
    taxonomy = load_taxonomy_mapping(taxonomy_path)
    record = _load_json(approval_path)
    expected_keys = {
        "approval_record_version",
        "artifact_path",
        "approved_artifact_fingerprint",
        "approved_mapping_fingerprint",
        "target_taxonomy_version",
        "approval_scope",
        "allowed_source_id",
        "approval_status",
        "approved_at_utc",
        "approving_authority",
        "approval_source",
        "historical_taxonomy_verified",
    }
    if set(record) != expected_keys:
        raise ConfigurationError("taxonomy approval record fields are invalid")
    expected_path = "configs/enrichment/sentiment/taxonomy_mapping_v1.1.0.json"
    if record["approval_record_version"] != "taxonomy-approval-v1":
        raise ConfigurationError("taxonomy approval record version is invalid")
    if record["artifact_path"] != expected_path:
        raise ConfigurationError("taxonomy approval references a different artifact")
    if resolve_config_path(taxonomy_path) != resolve_config_path(expected_path):
        raise ConfigurationError("taxonomy approval does not bind the loaded artifact")
    if record["approved_artifact_fingerprint"] != taxonomy.artifact_fingerprint:
        raise ConfigurationError("taxonomy approval artifact fingerprint mismatch")
    if record["approved_mapping_fingerprint"] != taxonomy.mapping_fingerprint:
        raise ConfigurationError("taxonomy approval mapping fingerprint mismatch")
    if (
        taxonomy.artifact_fingerprint
        != APPROVED_TRIPADVISOR_TAXONOMY_ARTIFACT_FINGERPRINT
        or taxonomy.mapping_fingerprint
        != APPROVED_TRIPADVISOR_TAXONOMY_MAPPING_FINGERPRINT
    ):
        raise ConfigurationError("taxonomy fingerprints differ from approved contract")
    if record["target_taxonomy_version"] != taxonomy.artifact.version:
        raise ConfigurationError("taxonomy approval target version mismatch")
    if (
        record["approval_scope"] != "tripadvisor_enrichment_reuse_only"
        or record["allowed_source_id"] != "tripadvisor"
        or source_id != "tripadvisor"
    ):
        raise ConfigurationError("taxonomy approval scope is not authorized")
    if record["approval_status"] != "approved":
        raise ConfigurationError("taxonomy approval is not active")
    if (
        record["approving_authority"] != "project_owner"
        or record["approval_source"] != "explicit_user_authorization"
        or record["historical_taxonomy_verified"] is not False
        or not isinstance(record["approved_at_utc"], str)
        or not record["approved_at_utc"].endswith("Z")
    ):
        raise ConfigurationError("taxonomy approval provenance is invalid")
    return TaxonomyApproval(
        artifact=TaxonomyArtifact(
            taxonomy.artifact.version,
            taxonomy.artifact.mappings,
            taxonomy.artifact.declared_fingerprint,
            True,
        ),
        artifact_fingerprint=taxonomy.artifact_fingerprint,
        mapping_fingerprint=taxonomy.mapping_fingerprint,
        record_version=str(record["approval_record_version"]),
        artifact_path=str(record["artifact_path"]),
        approval_scope=str(record["approval_scope"]),
        approved_at_utc=str(record["approved_at_utc"]),
        approving_authority=str(record["approving_authority"]),
    )


def load_reason_registry(path: str | Path) -> dict[str, Any]:
    value = _load_json(path)
    if value.get("registry_version") != "tripadvisor-enrichment-reuse-reasons-v1":
        raise ConfigurationError("reason registry version is invalid")
    rows = value.get("codes")
    if not isinstance(rows, list) or not rows:
        raise ConfigurationError("reason registry must contain codes")
    codes: list[str] = []
    for row in rows:
        if not isinstance(row, dict):
            raise ConfigurationError("reason code entry must be an object")
        required = {"code", "meaning", "stage", "severity", "handling", "scope"}
        if set(row) != required or any(row[key] in (None, "") for key in required):
            raise ConfigurationError("reason code entry is incomplete")
        if row["severity"] not in ALLOWED_SEVERITIES:
            raise ConfigurationError("reason severity is invalid")
        if row["scope"] not in ALLOWED_SCOPES:
            raise ConfigurationError("reason scope is invalid")
        codes.append(str(row["code"]))
    if len(codes) != len(set(codes)):
        raise ConfigurationError("reason codes must be unique")
    runtime_codes = {item.value for item in ReasonCode}
    if set(codes) != runtime_codes | {SNAPSHOT_REASON_CODE}:
        raise ConfigurationError("reason registry and runtime codes are incompatible")
    compatibility = value.get("compatibility")
    if not isinstance(compatibility, dict):
        raise ConfigurationError("reason compatibility classification is missing")
    classified = [code for group in compatibility.values() for code in group]
    if len(classified) != len(set(classified)) or set(classified) != set(codes):
        raise ConfigurationError("reason compatibility classification is invalid")
    if set(compatibility.get("future_validation_only", ())) != {
        "BRONZE_IDENTITY_MISSING",
        SNAPSHOT_REASON_CODE,
    }:
        raise ConfigurationError("future-only reason classification is invalid")
    return value


def load_evidence_contract(path: str | Path) -> dict[str, Any]:
    value = _load_json(path)
    if value.get("contract_version") != "tripadvisor-enrichment-reuse-evidence-v1":
        raise ConfigurationError("evidence contract version is invalid")
    datasets = value.get("datasets")
    if not isinstance(datasets, dict) or set(datasets) != EVIDENCE_DATASETS:
        raise ConfigurationError("evidence datasets are incomplete")
    for name, dataset in datasets.items():
        if not isinstance(dataset, dict):
            raise ConfigurationError(f"{name} dataset must be an object")
        columns = dataset.get("columns")
        logical_key = dataset.get("logical_key")
        if not isinstance(columns, dict) or not isinstance(logical_key, list):
            raise ConfigurationError(f"{name} schema or logical key is invalid")
        if not logical_key or any(key not in columns for key in logical_key):
            raise ConfigurationError(f"{name} logical key is not in schema")
        if len(logical_key) != len(set(logical_key)):
            raise ConfigurationError(f"{name} logical key contains duplicates")
    forbidden = set(datasets["exclusions"].get("forbidden_columns", ()))
    exclusion_columns = set(datasets["exclusions"]["columns"])
    if forbidden & exclusion_columns or "review_text" not in forbidden:
        raise ConfigurationError("exclusion raw-text policy is invalid")
    segment_forbidden = set(datasets["aspect_segments"].get("forbidden_columns", ()))
    segment_columns = set(datasets["aspect_segments"]["columns"])
    if segment_forbidden & segment_columns or "segment_text" not in segment_forbidden:
        raise ConfigurationError("segment data-minimization policy is invalid")
    candidate_required = {
        "review_id",
        "source_record_sk",
        "legacy_review_sentiment_id",
        "processing_run_id",
        "model_fingerprint",
        "config_fingerprint",
    }
    segment_required = {
        "review_id",
        "source_record_sk",
        "legacy_review_sentiment_id",
        "legacy_aspect_sentiment_id",
        "processing_run_id",
        "segment_ordinal",
        "segment_text_hash",
        "confidence",
        "model_fingerprint",
        "config_fingerprint",
    }
    if not candidate_required <= set(datasets["reuse_candidates"]["columns"]):
        raise ConfigurationError("candidate schema is incompatible with runtime")
    if not segment_required <= segment_columns:
        raise ConfigurationError("segment schema is incompatible with runtime")
    required_manifest = value.get("manifest_required_fields")
    if not isinstance(required_manifest, list) or len(required_manifest) != len(
        set(required_manifest)
    ):
        raise ConfigurationError("manifest required fields are invalid")
    return value


def canonical_rows_payload_hash(
    rows: list[dict[str, Any]], logical_key: list[str]
) -> str:
    """Hash newline-delimited canonical rows sorted by their complete key."""
    missing_key = any(any(key not in row for key in logical_key) for row in rows)
    if not logical_key or missing_key:
        raise ConfigurationError("canonical row is missing a logical-key field")
    ordered = sorted(rows, key=lambda row: tuple(str(row[key]) for key in logical_key))
    keys = [tuple(str(row[key]) for key in logical_key) for row in ordered]
    if len(keys) != len(set(keys)):
        raise ConfigurationError("canonical rows contain duplicate logical keys")
    payload = b"".join(canonical_json(row) + b"\n" for row in ordered)
    return "sha256:" + hashlib.sha256(payload).hexdigest()


def reuse_build_fingerprint(manifest: dict[str, Any]) -> str:
    fields = (
        "contract_version",
        "bronze_objects",
        "iceberg_snapshots",
        "taxonomy_artifact_fingerprint",
        "taxonomy_mapping_fingerprint",
        "reason_registry_version",
        "model_id",
        "model_fingerprint",
        "legacy_config_fingerprint",
        "preprocessing_provenance",
        "preprocessing_code_commit",
        "preprocessing_evidence_fingerprint",
    )
    missing = [field for field in fields if field not in manifest]
    if missing:
        raise ConfigurationError("reuse build inputs missing: " + ", ".join(missing))
    payload = {field: manifest[field] for field in fields}
    return sha256_fingerprint(payload)


def validate_evidence_manifest(
    manifest: dict[str, Any], contract: dict[str, Any]
) -> str:
    required = set(contract["manifest_required_fields"])
    missing = sorted(required - set(manifest))
    if missing:
        raise ConfigurationError("evidence manifest missing: " + ", ".join(missing))
    if manifest["contract_version"] != contract["contract_version"]:
        raise ConfigurationError("evidence manifest contract version mismatch")
    if (
        not isinstance(manifest["bronze_objects"], list)
        or not manifest["bronze_objects"]
    ):
        raise ConfigurationError("evidence manifest requires Bronze pins")
    if (
        not isinstance(manifest["iceberg_snapshots"], dict)
        or not manifest["iceberg_snapshots"]
    ):
        raise ConfigurationError("evidence manifest requires Iceberg snapshots")
    if set(manifest["iceberg_snapshots"]) != REQUIRED_SNAPSHOTS:
        raise ConfigurationError("evidence manifest snapshot set is incomplete")
    if set(manifest["datasets"]) != EVIDENCE_DATASETS:
        raise ConfigurationError("evidence manifest datasets are incomplete")
    for item in manifest["bronze_objects"]:
        if (
            not isinstance(item, dict)
            or set(item) != {"key", "sha256"}
            or not SHA256_PATTERN.fullmatch(str(item["sha256"]))
        ):
            raise ConfigurationError("Bronze pin is invalid")
    bronze_keys = [str(item["key"]) for item in manifest["bronze_objects"]]
    if bronze_keys != sorted(set(bronze_keys)):
        raise ConfigurationError("Bronze pins must be sorted and unique")
    for dataset in manifest["datasets"].values():
        if not isinstance(dataset, dict) or not {
            "objects",
            "payload_sha256",
            "row_count",
            "logical_key_min",
            "logical_key_max",
        } <= set(dataset):
            raise ConfigurationError("evidence dataset manifest is invalid")
        if not SHA256_PATTERN.fullmatch(str(dataset["payload_sha256"])):
            raise ConfigurationError("evidence payload hash is invalid")
        if not isinstance(dataset["row_count"], int) or dataset["row_count"] < 0:
            raise ConfigurationError("evidence row count is invalid")
        object_keys = [str(item.get("key")) for item in dataset["objects"]]
        if object_keys != sorted(set(object_keys)) or any(
            not SHA256_PATTERN.fullmatch(str(item.get("sha256")))
            for item in dataset["objects"]
        ):
            raise ConfigurationError("evidence objects must be pinned and sorted")
    expected_build_id = reuse_build_fingerprint(manifest)
    if manifest["reuse_build_id"] != expected_build_id:
        raise ConfigurationError("reuse build identity mismatch")
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_hash"}
    expected_manifest_hash = sha256_fingerprint(unsigned)
    if (
        "manifest_hash" in manifest
        and manifest["manifest_hash"] != expected_manifest_hash
    ):
        raise ConfigurationError("evidence manifest hash mismatch")
    return expected_manifest_hash


__all__ = [
    "APPROVED_TRIPADVISOR_TAXONOMY_ARTIFACT_FINGERPRINT",
    "APPROVED_TRIPADVISOR_TAXONOMY_MAPPING_FINGERPRINT",
    "TaxonomyApproval",
    "TaxonomyConfig",
    "canonical_json",
    "canonical_rows_payload_hash",
    "load_evidence_contract",
    "load_reason_registry",
    "load_taxonomy_mapping",
    "load_taxonomy_approval",
    "mappings_array_fingerprint",
    "reuse_build_fingerprint",
    "sha256_fingerprint",
    "validate_evidence_manifest",
]
