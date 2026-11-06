from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.silver.commit_tripadvisor_v2_candidate import (
    EMPTY_PAYLOAD_HASH,
    _args,
    _validate_candidate_then_write_evidence,
    _validate_hashes,
)
from travel_intelligence.silver.tripadvisor_v2 import SILVER_TABLES

BUILD_ID = "sha256:" + "1" * 64


def _objects():
    assembly = SimpleNamespace(input_build_id=BUILD_ID)
    evidence = SimpleNamespace(
        manifest_hash="sha256:" + "2" * 64,
        objects=(
            SimpleNamespace(
                payload_hash="sha256:" + "3" * 64,
                object_sha256="sha256:" + "4" * 64,
            ),
        ),
    )
    empty = {
        "place_rating_aspect_observation",
        "place_price_observation",
        "data_quality_issue",
    }
    candidate = SimpleNamespace(
        manifest_hash="sha256:" + "5" * 64,
        table_payloads={
            name: {
                "row_count": 0 if name in empty else 1,
                "payload_hash": (
                    EMPTY_PAYLOAD_HASH if name in empty else "sha256:" + "6" * 64
                ),
            }
            for name in SILVER_TABLES
        },
    )
    return assembly, evidence, candidate


def test_execution_hash_preflight_accepts_canonical_empty_sha256():
    assert EMPTY_PAYLOAD_HASH == (
        "sha256:e3b0c44298fc1c149afbf4c8996fb924"
        "27ae41e4649b934ca495991b7852b855"
    )
    _validate_hashes(*_objects())


def test_execution_hash_preflight_rejects_invalid_empty_hash():
    assembly, evidence, candidate = _objects()
    candidate.table_payloads["data_quality_issue"]["payload_hash"] = (
        "sha256:" + "0" * 64
    )
    with pytest.raises(RuntimeError, match="zero-row"):
        _validate_hashes(assembly, evidence, candidate)


def test_candidate_validation_failure_causes_zero_evidence_writes(monkeypatch):
    writes = []

    class Store:
        def get(self, key):
            return None

        def put(self, key, data, content_type):
            writes.append((key, data, content_type))

    monkeypatch.setattr(
        "scripts.silver.commit_tripadvisor_v2_candidate.plan_candidate",
        lambda rows, candidate: object(),
    )

    def reject(_build):
        raise ValueError("invalid SCD2")

    monkeypatch.setattr(
        "scripts.silver.commit_tripadvisor_v2_candidate.validate_candidate", reject
    )
    with pytest.raises(ValueError, match="invalid SCD2"):
        _validate_candidate_then_write_evidence(
            SimpleNamespace(rows=object()), object(), object(), Store()
        )
    assert writes == []


def test_commit_cli_defaults_to_read_only_preflight(monkeypatch):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "commit",
            "--manifest-key",
            "manifest.json",
            "--review-snapshot",
            "1",
            "--aspect-snapshot",
            "2",
            "--run-snapshot",
            "3",
            "--code-commit",
            "commit",
            "--execution-manifest-timestamp",
            "2026-11-04T00:00:00Z",
            "--expected-build-id",
            BUILD_ID,
            "--expected-evidence-manifest-hash",
            "sha256:" + "2" * 64,
            "--expected-candidate-manifest-hash",
            "sha256:" + "3" * 64,
            "--mode",
            "NEW",
        ],
    )
    assert _args().execute_writes is False
