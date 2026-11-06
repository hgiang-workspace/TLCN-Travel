from __future__ import annotations

from datetime import datetime

import pytest

from travel_intelligence.sentiment.reuse_read import (
    IcebergSnapshotPin,
    SnapshotConsistencyError,
)
from travel_intelligence.silver.tripadvisor_v2_read import (
    TripAdvisorSilverV2BuildAssembler,
    TripAdvisorSilverV2BuildInput,
    _parse_utc,
)


def _build(*, pins=(), snapshots=()):
    return TripAdvisorSilverV2BuildInput(
        bronze_pins=pins,
        snapshot_pins=snapshots,
        taxonomy_path="configs/enrichment/sentiment/taxonomy_mapping_v1.1.0.json",
        approval_path=(
            "configs/enrichment/sentiment/approvals/"
            "tripadvisor_taxonomy_mapping_v1.1.0_approval.json"
        ),
        current_config_fingerprint="sha256:config",
        code_commit="commit",
        code_artifacts={},
        reuse_identity_inputs={
            "contract_version": "tripadvisor-enrichment-reuse-evidence-v1",
            "reason_registry_version": "tripadvisor-enrichment-reuse-reasons-v1",
            "model_id": "visobert",
            "model_fingerprint": "sha256:model",
            "legacy_config_fingerprint": "sha256:config",
            "preprocessing_provenance": "INFERRED_FROM_CURRENT_CODE",
            "preprocessing_evidence_fingerprint": "sha256:evidence",
        },
    )


def test_assembly_requires_explicit_bronze_pins_before_any_read():
    assembler = TripAdvisorSilverV2BuildAssembler(None, None)
    with pytest.raises(SnapshotConsistencyError, match="Bronze pins"):
        assembler.assemble(_build())


def test_assembly_requires_exactly_three_unique_snapshot_pins():
    assembler = TripAdvisorSilverV2BuildAssembler(None, None)
    build = _build(
        pins=(object(),),
        snapshots=(IcebergSnapshotPin("review_sentiment", 1),),
    )
    with pytest.raises(SnapshotConsistencyError, match="three unique"):
        assembler.assemble(build)


def test_naive_or_missing_bronze_timestamp_fails_closed():
    with pytest.raises(SnapshotConsistencyError, match="timezone-naive"):
        _parse_utc(datetime(2026, 1, 1))
    with pytest.raises(SnapshotConsistencyError, match="missing"):
        _parse_utc(None)
