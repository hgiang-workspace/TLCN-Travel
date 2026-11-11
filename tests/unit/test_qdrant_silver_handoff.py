import json
from types import SimpleNamespace

import pytest

from travel_intelligence.qdrant.silver_v2 import load_silver_manifest
from travel_intelligence.silver.candidate_writer import (
    CandidateBuild,
    CandidateState,
    mark_ready,
)
from travel_intelligence.silver.tripadvisor_v2 import SILVER_TABLES, PreparedSilverRows


def test_silver_ready_automatically_exports_downstream_pins(tmp_path, monkeypatch):
    path = tmp_path / "ready.json"
    monkeypatch.setenv("SILVER_READY_MANIFEST", str(path))
    pins = {table: number + 1 for number, table in enumerate(SILVER_TABLES)}
    manifest = SimpleNamespace(
        manifest_hash="candidate-hash",
        build_id="test-build",
        table_payloads={},
        evidence_manifest_hash="evidence-hash",
    )
    build = CandidateBuild(
        manifest,
        PreparedSilverRows({}),
        CandidateState.VERIFIED,
        {},
        pins,
        tuple(SILVER_TABLES),
    )
    _, ready = mark_ready(build)
    build_id, selected = load_silver_manifest(path)
    assert build_id == "test-build"
    assert selected == {
        name: pins[name]
        for name in ("review", "review_sentiment", "review_aspect_sentiment")
    }
    assert json.loads(path.read_text())["manifest_hash"] == ready.manifest_hash
    payload = json.loads(path.read_text())
    payload["table_snapshots"]["review"] += 1
    path.write_text(json.dumps(payload))
    with pytest.raises(ValueError, match="fingerprint mismatch"):
        load_silver_manifest(path)


def test_unverified_silver_never_exports_handoff(tmp_path, monkeypatch):
    path = tmp_path / "ready.json"
    monkeypatch.setenv("SILVER_READY_MANIFEST", str(path))
    build = CandidateBuild(
        None, PreparedSilverRows({}), CandidateState.COMMITTED, {}, {}, ()
    )
    with pytest.raises(RuntimeError, match="VERIFIED"):
        mark_ready(build)
    assert not path.exists()
