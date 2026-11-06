from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path

import pytest

from travel_intelligence.common.configuration import (
    ConfigurationError,
    default_config_paths,
    load_validated,
)
from travel_intelligence.sentiment.reuse import ReasonCode
from travel_intelligence.sentiment.reuse_config import (
    canonical_json,
    canonical_rows_payload_hash,
    load_evidence_contract,
    load_reason_registry,
    load_taxonomy_approval,
    load_taxonomy_mapping,
    mappings_array_fingerprint,
    reuse_build_fingerprint,
    sha256_fingerprint,
    validate_evidence_manifest,
)

TAXONOMY = "configs/enrichment/sentiment/taxonomy_mapping_v1.1.0.json"
REASONS = "configs/enrichment/sentiment/reuse_reason_codes_v1.json"
EVIDENCE = "configs/enrichment/sentiment/reuse_evidence_contract_v1.json"
APPROVAL = (
    "configs/enrichment/sentiment/approvals/"
    "tripadvisor_taxonomy_mapping_v1.1.0_approval.json"
)


def reuse_identity_vector():
    return {
        "contract_version": "tripadvisor-enrichment-reuse-evidence-v1",
        "bronze_objects": [
            {"key": "bronze/a.json", "sha256": "sha256:" + "a" * 64},
            {"key": "bronze/a.parquet", "sha256": "sha256:" + "b" * 64},
        ],
        "iceberg_snapshots": {
            "review_aspect_sentiment": 22,
            "review_enrichment_run": 33,
            "review_sentiment": 11,
        },
        "taxonomy_artifact_fingerprint": (
            "sha256:1cd9522440a574b2e94faa9491801db26c8890f0c5bf8634cc461b069c351cc2"
        ),
        "taxonomy_mapping_fingerprint": (
            "sha256:77374a24e7f0a1f89300cc4d8178138d9be4f6a0f08f151d0e28f44665d38b16"
        ),
        "reason_registry_version": "tripadvisor-enrichment-reuse-reasons-v1",
        "model_id": "visobert",
        "model_fingerprint": "sha256:" + "c" * 64,
        "legacy_config_fingerprint": "sha256:" + "d" * 64,
        "preprocessing_provenance": "INFERRED_FROM_CURRENT_CODE",
        "preprocessing_code_commit": "0123456789abcdef",
        "preprocessing_evidence_fingerprint": "sha256:" + "e" * 64,
    }


def write_contract(tmp_path, name, value):
    path = tmp_path / name
    path.write_text(json.dumps(value), encoding="utf-8")
    return path


def test_taxonomy_has_exact_seven_identity_mappings_and_pending_approval():
    config = load_taxonomy_mapping(TAXONOMY)
    assert config.artifact.version == "1.1.0"
    assert len(config.artifact.mappings) == 7
    assert all(key == value for key, value in config.artifact.mappings.items())
    assert config.approval_status == "pending_explicit_approval"
    assert config.artifact.approved_for_publication is False
    assert config.artifact_fingerprint == (
        "sha256:1cd9522440a574b2e94faa9491801db26c8890f0c5bf8634cc461b069c351cc2"
    )
    assert config.mappings_array_fingerprint == (
        "sha256:66344dca3c12fceef2e6d6a564e1a0d352cb7d1f1a483aa3a1d66876b223b814"
    )
    assert config.mapping_fingerprint == (
        "sha256:77374a24e7f0a1f89300cc4d8178138d9be4f6a0f08f151d0e28f44665d38b16"
    )
    _, target_config_fp = load_validated(
        "aspect_keywords", default_config_paths()["aspect_keywords"]
    )
    assert target_config_fp == (
        "sha256:7f7b87ece60f2376bdfb9eb1cc1735f3d70531d19c93c2f2e64e025c25134f2f"
    )


def test_canonical_fingerprint_is_order_independent_and_reproducible():
    first = {"b": [2, 1], "a": "Tiếng Việt"}
    second = {"a": "Tiếng Việt", "b": [2, 1]}
    assert canonical_json(first) == canonical_json(second)
    assert sha256_fingerprint(first) == sha256_fingerprint(second)
    assert load_taxonomy_mapping(TAXONOMY).artifact_fingerprint == (
        load_taxonomy_mapping(TAXONOMY).artifact_fingerprint
    )
    value = json.loads(open(TAXONOMY, encoding="utf-8").read())
    assert (
        mappings_array_fingerprint(value["canonical_payload"]["mappings"])
        == (value["declared_mappings_array_fingerprint"])
    )


def test_taxonomy_rejects_missing_mapping_bad_hash_and_fake_approval(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(
        "travel_intelligence.sentiment.reuse_config.resolve_config_path",
        lambda path: Path(path),
    )
    value = json.loads(open(TAXONOMY, encoding="utf-8").read())
    missing = deepcopy(value)
    missing["canonical_payload"]["mappings"].pop()
    with pytest.raises(ConfigurationError, match="seven"):
        load_taxonomy_mapping(write_contract(tmp_path, "missing.json", missing))
    bad_hash = deepcopy(value)
    bad_hash["declared_artifact_fingerprint"] = "sha256:bad"
    with pytest.raises(ConfigurationError, match="fingerprint"):
        load_taxonomy_mapping(write_contract(tmp_path, "bad-hash.json", bad_hash))
    fake = deepcopy(value)
    fake["approval"]["status"] = "approved"
    with pytest.raises(ConfigurationError, match="approver"):
        load_taxonomy_mapping(write_contract(tmp_path, "fake.json", fake))


def test_separate_taxonomy_approval_is_bound_and_scope_limited():
    approval = load_taxonomy_approval(TAXONOMY, APPROVAL, source_id="tripadvisor")
    assert approval.artifact.approved_for_publication is True
    assert approval.artifact_fingerprint == (
        "sha256:1cd9522440a574b2e94faa9491801db26c8890f0c5bf8634cc461b069c351cc2"
    )
    assert approval.mapping_fingerprint == (
        "sha256:77374a24e7f0a1f89300cc4d8178138d9be4f6a0f08f151d0e28f44665d38b16"
    )
    assert approval.artifact_fingerprint != approval.mapping_fingerprint
    assert approval.approval_scope == "tripadvisor_enrichment_reuse_only"
    assert approval.approving_authority == "project_owner"
    with pytest.raises(ConfigurationError, match="scope"):
        load_taxonomy_approval(TAXONOMY, APPROVAL, source_id="foody")


def test_taxonomy_approval_fails_closed_on_missing_or_tampered_record(
    tmp_path, monkeypatch
):
    value = json.loads(open(APPROVAL, encoding="utf-8").read())
    tampered = deepcopy(value)
    tampered["approved_artifact_fingerprint"] = "sha256:" + "0" * 64
    path = write_contract(tmp_path, "approval.json", tampered)
    original = __import__(
        "travel_intelligence.sentiment.reuse_config", fromlist=["resolve_config_path"]
    ).resolve_config_path
    monkeypatch.setattr(
        "travel_intelligence.sentiment.reuse_config.resolve_config_path",
        lambda item: path if Path(item) == path else original(item),
    )
    with pytest.raises(ConfigurationError, match="artifact fingerprint"):
        load_taxonomy_approval(TAXONOMY, path, source_id="tripadvisor")
    with pytest.raises(ConfigurationError):
        load_taxonomy_approval(
            TAXONOMY, tmp_path / "missing.json", source_id="tripadvisor"
        )


def test_reason_registry_is_unique_and_runtime_compatible():
    registry = load_reason_registry(REASONS)
    codes = [row["code"] for row in registry["codes"]]
    assert len(codes) == len(set(codes))
    assert {item.value for item in ReasonCode} < set(codes)
    assert "SNAPSHOT_CONSISTENCY_FAILURE" in codes
    assert all(row["severity"] in {"blocking", "warning"} for row in registry["codes"])


def test_reason_registry_rejects_duplicate_or_missing_runtime_code(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(
        "travel_intelligence.sentiment.reuse_config.resolve_config_path",
        lambda path: Path(path),
    )
    value = json.loads(open(REASONS, encoding="utf-8").read())
    duplicate = deepcopy(value)
    duplicate["codes"].append(deepcopy(duplicate["codes"][0]))
    with pytest.raises(ConfigurationError, match="unique"):
        load_reason_registry(write_contract(tmp_path, "duplicate.json", duplicate))
    missing = deepcopy(value)
    missing["codes"].pop()
    with pytest.raises(ConfigurationError, match="incompatible"):
        load_reason_registry(write_contract(tmp_path, "missing-reason.json", missing))
    unknown = deepcopy(value)
    unknown["codes"].append(
        {
            "code": "UNKNOWN_CODE",
            "meaning": "unknown",
            "stage": "test",
            "severity": "blocking",
            "handling": "reject",
            "scope": "build",
        }
    )
    unknown["compatibility"]["future_validation_only"].append("UNKNOWN_CODE")
    with pytest.raises(ConfigurationError, match="incompatible"):
        load_reason_registry(write_contract(tmp_path, "unknown.json", unknown))


def valid_manifest(contract):
    manifest = {
        "contract_version": contract["contract_version"],
        "reuse_build_id": "pending",
        "created_at_utc": "2026-11-03T00:00:00Z",
        "bronze_objects": [{"key": "bronze/a.parquet", "sha256": "sha256:" + "a" * 64}],
        "iceberg_snapshots": {
            "review_aspect_sentiment": 122,
            "review_enrichment_run": 123,
            "review_sentiment": 121,
        },
        "taxonomy_artifact_fingerprint": "sha256:" + "b" * 64,
        "taxonomy_mapping_fingerprint": "sha256:" + "c" * 64,
        "reason_registry_version": "tripadvisor-enrichment-reuse-reasons-v1",
        "model_id": "visobert",
        "model_fingerprint": "sha256:" + "d" * 64,
        "legacy_config_fingerprint": "sha256:" + "e" * 64,
        "preprocessing_provenance": "INFERRED_FROM_CURRENT_CODE",
        "preprocessing_code_commit": "commit",
        "preprocessing_evidence_fingerprint": "sha256:" + "f" * 64,
        "datasets": {
            name: {
                "objects": [
                    {
                        "key": f"evidence/{name}.parquet",
                        "sha256": "sha256:" + "1" * 64,
                    }
                ],
                "payload_sha256": "sha256:" + "2" * 64,
                "row_count": 0,
                "logical_key_min": None,
                "logical_key_max": None,
            }
            for name in contract["datasets"]
        },
    }
    manifest["reuse_build_id"] = reuse_build_fingerprint(manifest)
    return manifest


def test_evidence_schemas_keys_and_raw_text_policy_are_consistent():
    contract = load_evidence_contract(EVIDENCE)
    assert set(contract["datasets"]) == {
        "reuse_candidates",
        "aspect_segments",
        "exclusions",
    }
    exclusions = contract["datasets"]["exclusions"]
    assert "review_text" in exclusions["forbidden_columns"]
    assert "review_text" not in exclusions["columns"]
    segments = contract["datasets"]["aspect_segments"]
    assert "segment_text" in segments["forbidden_columns"]
    assert "segment_text" not in segments["columns"]
    assert "segment_text_hash" in segments["columns"]
    assert contract["retention"]["immutable"] is True


def test_manifest_validation_is_deterministic_and_rejects_missing_refs():
    contract = load_evidence_contract(EVIDENCE)
    manifest = valid_manifest(contract)
    assert validate_evidence_manifest(manifest, contract) == (
        validate_evidence_manifest(deepcopy(manifest), contract)
    )
    del manifest["taxonomy_artifact_fingerprint"]
    with pytest.raises(ConfigurationError, match="missing"):
        validate_evidence_manifest(manifest, contract)


def test_reuse_build_fingerprint_golden_vector_is_input_only():
    inputs = reuse_identity_vector()
    expected = (
        "sha256:68c8d3fe7921145cc737f99cf969f8977fea85a74984665b6fd8abbd17c8efb2"
    )
    assert reuse_build_fingerprint(inputs) == expected
    downstream = {
        **inputs,
        "evidence_manifest_hash": "sha256:" + "1" * 64,
        "silver_snapshot_id": 99,
        "runtime_timestamp": "2099-01-01T00:00:00Z",
    }
    assert reuse_build_fingerprint(downstream) == expected
    changed = deepcopy(inputs)
    changed["bronze_objects"][1]["sha256"] = "sha256:" + "f" * 64
    assert reuse_build_fingerprint(changed) != expected


def test_payload_hash_and_logical_keys_are_order_independent_and_unique():
    rows = [
        {"reuse_build_id": "build", "evidence_id": "b", "value": 2},
        {"reuse_build_id": "build", "evidence_id": "a", "value": 1},
    ]
    key = ["reuse_build_id", "evidence_id"]
    assert canonical_rows_payload_hash(rows, key) == canonical_rows_payload_hash(
        list(reversed(rows)), key
    )
    with pytest.raises(ConfigurationError, match="duplicate"):
        canonical_rows_payload_hash([rows[0], deepcopy(rows[0])], key)


def test_manifest_rejects_snapshot_and_hash_integrity_failures():
    contract = load_evidence_contract(EVIDENCE)
    manifest = valid_manifest(contract)
    manifest["iceberg_snapshots"].pop("review_sentiment")
    with pytest.raises(ConfigurationError, match="snapshot set"):
        validate_evidence_manifest(manifest, contract)
    manifest = valid_manifest(contract)
    manifest["manifest_hash"] = "sha256:" + "0" * 64
    with pytest.raises(ConfigurationError, match="manifest hash"):
        validate_evidence_manifest(manifest, contract)
