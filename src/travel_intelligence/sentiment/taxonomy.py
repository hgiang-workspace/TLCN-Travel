"""Native TripAdvisor taxonomy loading without Silver v1 reuse dependencies."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from travel_intelligence.common.configuration import (
    ConfigurationError,
    default_config_paths,
    load_validated,
    resolve_config_path,
)
from travel_intelligence.common.fingerprint import sha256_fingerprint

EXPECTED_ASPECTS = frozenset(
    {"ambiance", "cleanliness", "food", "location", "price", "service", "speed"}
)


@dataclass(frozen=True)
class NativeTaxonomyArtifact:
    version: str
    mappings: Mapping[str, str]
    declared_fingerprint: str


@dataclass(frozen=True)
class NativeTaxonomyConfig:
    artifact: NativeTaxonomyArtifact
    artifact_fingerprint: str
    mapping_fingerprint: str
    approval_status: str


def taxonomy_mapping_fingerprint(version: str, mappings: Mapping[str, str]) -> str:
    """Keep the established mapping fingerprint shape for native inference."""
    return sha256_fingerprint({"version": version, "mappings": dict(mappings)})


def _load_json(path: str | Path) -> dict[str, Any]:
    resolved = resolve_config_path(path)
    try:
        value = json.loads(resolved.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigurationError(f"invalid taxonomy JSON: {resolved}") from exc
    if not isinstance(value, dict):
        raise ConfigurationError("taxonomy root must be an object")
    return value


def load_taxonomy_mapping(path: str | Path) -> NativeTaxonomyConfig:
    """Load the approved current taxonomy used by native enrichment.

    Native inference needs the immutable mapping artifact, but does not claim
    the historical-reuse approval scope that was specific to Silver v1.
    """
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
    mappings: dict[str, str] = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ConfigurationError("taxonomy mapping row must be an object")
        legacy = row.get("legacy_label")
        target = row.get("mapped_label")
        if not isinstance(legacy, str) or not isinstance(target, str):
            raise ConfigurationError("taxonomy mapping labels are invalid")
        if legacy in mappings:
            raise ConfigurationError("duplicate legacy taxonomy label")
        mappings[legacy] = target
    if set(mappings) != EXPECTED_ASPECTS or set(mappings.values()) != EXPECTED_ASPECTS:
        raise ConfigurationError("taxonomy labels must map exactly one-to-one")
    if any(source != target for source, target in mappings.items()):
        raise ConfigurationError("only exact verified identity mappings are allowed")
    target_config, target_fp = load_validated(
        "aspect_keywords", default_config_paths()["aspect_keywords"]
    )
    if (
        target_config.get("version") != "1.1.0"
        or set(target_config.get("aspects", {})) != EXPECTED_ASPECTS
        or payload.get("target_taxonomy_config_fingerprint") != target_fp
    ):
        raise ConfigurationError("target taxonomy configuration is incompatible")
    artifact_fp = sha256_fingerprint(payload)
    mapping_fp = taxonomy_mapping_fingerprint("1.1.0", mappings)
    if value.get("declared_artifact_fingerprint") != artifact_fp:
        raise ConfigurationError("taxonomy artifact fingerprint mismatch")
    if value.get("declared_mapping_fingerprint") != mapping_fp:
        raise ConfigurationError("taxonomy mapping fingerprint mismatch")
    status = approval.get("status")
    if status not in {"pending_explicit_approval", "approved", "rejected"}:
        raise ConfigurationError("taxonomy approval status is invalid")
    return NativeTaxonomyConfig(
        artifact=NativeTaxonomyArtifact("1.1.0", mappings, mapping_fp),
        artifact_fingerprint=artifact_fp,
        mapping_fingerprint=mapping_fp,
        approval_status=str(status),
    )
