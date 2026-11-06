from __future__ import annotations

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from travel_intelligence.sentiment.reuse import (
    LegacyAspectSegment,
    ReasonCode,
    exclusion,
)
from travel_intelligence.sentiment.reuse_config import load_evidence_contract
from travel_intelligence.sentiment.reuse_evidence import (
    EvidenceWriteAuthorization,
    EvidenceWriteError,
    evidence_rows_from_assembly,
    plan_evidence,
    referenced_evidence_keys,
    write_evidence,
)

CONTRACT = "configs/enrichment/sentiment/reuse_evidence_contract_v1.json"
DQ_REASONS = "configs/silver/tripadvisor_data_quality_reason_codes_v1.json"
BUILD_ID = "sha256:" + "9" * 64


def _value(notation, field):
    kind = notation[:-1]
    if kind == "string":
        return f"{field}-value"
    if kind == "int64":
        return 1
    if kind == "float64":
        return 0.5
    if kind == "boolean":
        return False
    if kind == "timestamp_us":
        return datetime(2026, 11, 3, tzinfo=timezone.utc)
    raise AssertionError(kind)


def evidence_rows():
    contract = load_evidence_contract(CONTRACT)
    rows = {
        name: [
            {
                field: _value(notation, field)
                for field, notation in spec["columns"].items()
            }
        ]
        for name, spec in contract["datasets"].items()
    }
    rows["exclusions"][0]["reason_code"] = "PREDICTION_MISSING"
    rows["exclusions"][0]["evidence_json"] = '{"review_id":"review-1"}'
    return contract, rows


class MemoryStore:
    def __init__(self):
        self.objects = {}

    def get(self, key):
        return self.objects.get(key)

    def put(self, key, data, content_type):
        self.objects[key] = data


def test_evidence_plan_is_deterministic_minimized_and_retention_protected():
    contract, rows = evidence_rows()
    first = plan_evidence(
        reuse_build_id=BUILD_ID,
        datasets=rows,
        contract=contract,
        input_lineage={"snapshot": 1},
    )
    second = plan_evidence(
        reuse_build_id=BUILD_ID,
        datasets=rows,
        contract=contract,
        input_lineage={"snapshot": 1},
    )
    assert first == second
    assert referenced_evidence_keys(first) == frozenset(
        item.object_key for item in first.objects
    )
    assert all("review_text" not in row for values in rows.values() for row in values)
    assert first.manifest_hash == (
        "sha256:000e41c5716e1a266da8f083bd37f0c311fa3e15df3a652514f1e236437211ed"
    )
    assert [item.object_key for item in first.objects] == [
        "evidence/tripadvisor/enrichment_reuse/"
        "contract_version=tripadvisor-enrichment-reuse-evidence-v1/"
        f"reuse_build_id={BUILD_ID}/dataset=aspect_segments/"
        "part-00000-64b04fd3f698ee39530ca329d07e5205b61a82db963b5b6930453a2ba940b9af.parquet",
        "evidence/tripadvisor/enrichment_reuse/"
        "contract_version=tripadvisor-enrichment-reuse-evidence-v1/"
        f"reuse_build_id={BUILD_ID}/dataset=exclusions/"
        "part-00001-9d6878493d9cd320dac8e6390051efb808380b2ea96cf97ea7c0de9786dfe29c.parquet",
        "evidence/tripadvisor/enrichment_reuse/"
        "contract_version=tripadvisor-enrichment-reuse-evidence-v1/"
        f"reuse_build_id={BUILD_ID}/dataset=reuse_candidates/"
        "part-00002-144031602035c7c68390ef941e4a57d7f45e175579de827e16c9d95b3e2816f2.parquet",
    ]
    assert [item.object_sha256 for item in first.objects] == [
        "sha256:8e5f10a658c9b62eea316a74f94eccd55f47c1ffeafbb701c2ca66a82b206d3a",
        "sha256:a43352c114c3ea8439cd16aa4b004136f985ee6bb16670b4e37aa6301d0aaf22",
        "sha256:c8466ec75eb31c327c91b8edce45269c9f0f18f9aa43a0d7ca9fbea46d2c54e5",
    ]


def test_evidence_write_defaults_to_no_write_and_is_idempotent():
    contract, rows = evidence_rows()
    plan = plan_evidence(
        reuse_build_id=BUILD_ID,
        datasets=rows,
        contract=contract,
        input_lineage={"snapshot": 1},
    )
    store = MemoryStore()
    with pytest.raises(EvidenceWriteError, match="explicit authorization"):
        write_evidence(plan, store)
    assert store.objects == {}
    authorization = EvidenceWriteAuthorization(allow_evidence_writes=True)
    assert write_evidence(plan, store, authorization=authorization) == write_evidence(
        plan, store, authorization=authorization
    )


def test_evidence_collision_and_raw_text_fail_closed():
    contract, rows = evidence_rows()
    plan = plan_evidence(
        reuse_build_id=BUILD_ID,
        datasets=rows,
        contract=contract,
        input_lineage={"snapshot": 1},
    )
    store = MemoryStore()
    store.objects[plan.objects[0].object_key] = b"different"
    with pytest.raises(EvidenceWriteError, match="collision"):
        write_evidence(
            plan,
            store,
            authorization=EvidenceWriteAuthorization(allow_evidence_writes=True),
        )
    rows["exclusions"][0]["review_text"] = "forbidden"
    with pytest.raises(EvidenceWriteError, match="raw review"):
        plan_evidence(
            reuse_build_id=BUILD_ID,
            datasets=rows,
            contract=contract,
            input_lineage={"snapshot": 1},
        )


def test_silver_data_quality_registry_is_versioned_and_unique():
    registry = json.loads(open(DQ_REASONS, encoding="utf-8").read())
    assert registry["registry_version"] == "tripadvisor-silver-v2-dq-v1"
    codes = [row["code"] for row in registry["codes"]]
    assert len(codes) == len(set(codes))
    assert "PREDICTION_MISSING" not in codes
    assert {row["severity"] for row in registry["codes"]} <= {
        "blocking",
        "warning",
    }


def test_missing_prediction_is_preserved_as_minimized_exclusion_evidence():
    item = exclusion(
        subject_id="review-1",
        stage="identity_match",
        reason_code=ReasonCode.PREDICTION_MISSING,
        evidence={"review_id": "review-1"},
    )
    assembly = SimpleNamespace(
        input_build_id=BUILD_ID,
        rows=SimpleNamespace(tables={"review_aspect_sentiment": ()}),
        selected_generations=(),
        preserved_segments=(),
        exclusions=(item,),
    )
    rows = evidence_rows_from_assembly(
        assembly,
        taxonomy_mapping={},
        generation_finished_at={},
        execution_manifest_timestamp_utc=datetime(
            2026, 11, 3, tzinfo=timezone.utc
        ),
    )
    assert rows["exclusions"][0]["reason_code"] == "PREDICTION_MISSING"
    assert rows["exclusions"][0]["observed_at_utc"] == datetime(
        2026, 11, 3, tzinfo=timezone.utc
    )
    assert "review_text" not in rows["exclusions"][0]["evidence_json"]


def test_nonwinning_segment_is_still_preserved_as_evidence():
    segment = LegacyAspectSegment(
        "aspect-1",
        "sentiment-1",
        "review-1",
        "source-1",
        "service",
        "positive",
        0.8,
        "sha256:segment",
        0,
        "run-1",
        "visobert",
        "sha256:model",
        "sha256:config",
    )
    assembly = SimpleNamespace(
        input_build_id=BUILD_ID,
        rows=SimpleNamespace(tables={"review_aspect_sentiment": ()}),
        selected_generations=(),
        preserved_segments=(segment,),
        exclusions=(),
    )
    rows = evidence_rows_from_assembly(
        assembly,
        taxonomy_mapping={"service": "service"},
        generation_finished_at={},
        execution_manifest_timestamp_utc=datetime(
            2026, 11, 3, tzinfo=timezone.utc
        ),
    )
    assert len(rows["aspect_segments"]) == 1
    assert rows["aspect_segments"][0]["selected_for_review_aspect"] is False
