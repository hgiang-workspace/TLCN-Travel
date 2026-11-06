from __future__ import annotations

import json
from copy import deepcopy
from datetime import datetime, timezone

import pytest

from travel_intelligence.sentiment.reuse import (
    AspectAggregate,
    AspectAggregationResult,
    GenerationSelection,
    LegacyAspectSegment,
    LegacySentiment,
    bronze_review,
)
from travel_intelligence.sentiment.reuse_config import load_taxonomy_approval
from travel_intelligence.silver.candidate_writer import (
    CandidateState,
    CandidateWriteError,
    PartialCommitError,
    WriteAuthorization,
    commit_candidate,
    mark_ready,
    normalize_rows_for_spark,
    plan_candidate,
    plan_orphan_cleanup,
    prepare_resume,
    validate_candidate,
    verify_candidate,
)
from travel_intelligence.silver.tripadvisor_v2 import (
    SILVER_TABLES,
    BronzeObjectPin,
    PreparedSilverRows,
    SnapshotPin,
    TripAdvisorBronzeRecord,
    build_candidate_manifest,
    build_scd2_versions,
    dry_run_write_plan,
    prepare_tripadvisor_rows,
    table_payload_hash,
    validate_candidate_rows,
)

TAXONOMY = "configs/enrichment/sentiment/taxonomy_mapping_v1.1.0.json"
APPROVAL = (
    "configs/enrichment/sentiment/approvals/"
    "tripadvisor_taxonomy_mapping_v1.1.0_approval.json"
)
BUILD_ID = "sha256:" + "9" * 64


def fixture_rows():
    text = "Dịch vụ tốt"
    bronze = bronze_review("tripadvisor", "batch-a", 4, 0, text)
    sentiment = LegacySentiment(
        "sent-1",
        bronze.identity.review_id,
        bronze.identity.source_record_sk,
        "tripadvisor",
        "batch-a",
        4,
        bronze.review_text_hash,
        "positive",
        0.9,
        "visobert",
        "sha256:model",
        "sha256:config",
        "run-1",
        "release-1",
    )
    selection = GenerationSelection(bronze, sentiment, (sentiment,), ())
    segment = LegacyAspectSegment(
        "aspect-1",
        "sent-1",
        bronze.identity.review_id,
        bronze.identity.source_record_sk,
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
    aggregation = AspectAggregationResult(
        (
            AspectAggregate(
                bronze.identity.review_id, "sent-1", "service", segment, 1, (segment,)
            ),
        ),
        (segment,),
        (),
    )
    record = TripAdvisorBronzeRecord(
        "batch-a",
        4,
        "s3://bronze/a.parquet",
        "sha256:" + "a" * 64,
        "sha256:" + "b" * 64,
        {
            "entity_name": "A",
            "rating": 4.5,
            "rating_service": 4.0,
            "price_min": 10.0,
            "reviews": [
                {"detail_review": text, "rating": 5, "language": "vi", "index": 7}
            ],
        },
        datetime(2026, 11, 1, tzinfo=timezone.utc),
        "raw-a",
        "https://example.test/a",
    )
    approval = load_taxonomy_approval(TAXONOMY, APPROVAL, source_id="tripadvisor")
    rows = prepare_tripadvisor_rows(
        record,
        {0: selection},
        {0: aggregation},
        build_id=BUILD_ID,
        taxonomy_version="1.1.0",
        taxonomy_mapping_fingerprint=approval.mapping_fingerprint,
    )
    return record, rows


def test_deterministic_rows_preserve_identity_and_review_eligibility():
    _, first = fixture_rows()
    _, second = fixture_rows()
    assert first == second
    assert len(first.tables["review"]) == 1
    assert (
        first.tables["review"][0]["review_sk"]
        == first.tables["review_sentiment"][0]["review_sk"]
    )
    record, _ = fixture_rows()
    empty = prepare_tripadvisor_rows(
        record,
        {},
        {},
        build_id=BUILD_ID,
        taxonomy_version="1.1.0",
        taxonomy_mapping_fingerprint="sha256:mapping",
    )
    assert empty.tables["review"] == ()


def test_identity_or_text_mismatch_fails_closed():
    record, _ = fixture_rows()
    bronze = bronze_review("tripadvisor", "different", 4, 0, "Dịch vụ tốt")
    sentiment = LegacySentiment(
        "s",
        bronze.identity.review_id,
        bronze.identity.source_record_sk,
        "tripadvisor",
        "different",
        4,
        bronze.review_text_hash,
        "positive",
        0.9,
        "m",
        "mf",
        "cf",
        "run",
        "rel",
    )
    selection = GenerationSelection(bronze, sentiment, (sentiment,), ())
    with pytest.raises(ValueError, match="identity"):
        prepare_tripadvisor_rows(
            record,
            {0: selection},
            {},
            build_id="b",
            taxonomy_version="1.1.0",
            taxonomy_mapping_fingerprint="fp",
        )


def test_scd2_boundaries_and_same_time_conflict():
    _, rows = fixture_rows()
    first = dict(rows.tables["source_place"][0])
    second = dict(first)
    second["effective_from_utc"] = datetime(2026, 11, 2, tzinfo=timezone.utc)
    second["attribute_hash"] = "sha256:new"
    versions = build_scd2_versions([second, first])
    assert versions[0]["effective_to_utc"] == versions[1]["effective_from_utc"]
    assert versions[0]["is_current"] is False
    conflict = dict(first, attribute_hash="sha256:conflict")
    with pytest.raises(ValueError, match="same-time"):
        build_scd2_versions([first, conflict])


def test_scd2_three_versions_are_closed_deterministic_and_preserve_lineage():
    _, rows = fixture_rows()
    first = dict(rows.tables["source_place"][0])
    second = dict(
        first,
        effective_from_utc=datetime(2026, 11, 2, tzinfo=timezone.utc),
        attribute_hash="sha256:second",
        source_place_version_sk="version-2",
        first_seen_source_record_sk="source-2",
    )
    third = dict(
        first,
        effective_from_utc=datetime(2026, 11, 3, tzinfo=timezone.utc),
        attribute_hash="sha256:third",
        source_place_version_sk="version-3",
        first_seen_source_record_sk="source-3",
    )
    expected = build_scd2_versions([third, first, second])
    rerun = build_scd2_versions([second, third, first])

    assert expected == rerun
    assert [row["is_current"] for row in expected] == [False, False, True]
    assert expected[0]["effective_to_utc"] == expected[1]["effective_from_utc"]
    assert expected[1]["effective_to_utc"] == expected[2]["effective_from_utc"]
    assert expected[2]["effective_to_utc"] is None
    assert {row["first_seen_source_record_sk"] for row in expected} == {
        first["first_seen_source_record_sk"],
        "source-2",
        "source-3",
    }
    assert table_payload_hash(expected, ("source_place_version_sk",)) == (
        table_payload_hash(rerun, ("source_place_version_sk",))
    )


def test_duplicate_keys_and_broken_foreign_keys_are_rejected():
    _, rows = fixture_rows()
    tables = dict(rows.tables)
    tables["review"] = tables["review"] * 2
    with pytest.raises(ValueError, match="duplicate"):
        validate_candidate_rows(PreparedSilverRows(tables))
    tables = dict(rows.tables)
    tables["review_sentiment"] = (
        dict(tables["review_sentiment"][0], review_sk="missing"),
    )
    with pytest.raises(ValueError, match="broken review"):
        validate_candidate_rows(PreparedSilverRows(tables))


def test_manifest_and_dry_run_plan_are_deterministic_and_non_writing():
    _, rows = fixture_rows()
    approval_record = json.loads(open(APPROVAL, encoding="utf-8").read())
    kwargs = dict(
        bronze_objects=[BronzeObjectPin("s3://bronze/a.parquet", "sha256:" + "a" * 64)],
        enrichment_snapshots=[
            SnapshotPin("review_sentiment", "1"),
            SnapshotPin("review_aspect_sentiment", "2"),
            SnapshotPin("review_enrichment_run", "3"),
        ],
        taxonomy_artifact_fingerprint=approval_record["approved_artifact_fingerprint"],
        taxonomy_mapping_fingerprint=approval_record["approved_mapping_fingerprint"],
        taxonomy_approval_record=approval_record,
        evidence_manifest_hash="sha256:" + "e" * 64,
    )
    first = build_candidate_manifest(rows, **kwargs)
    second = build_candidate_manifest(rows, **deepcopy(kwargs))
    assert first == second
    assert first.manifest_hash == (
        "sha256:c02a2ff50ce8a2748c24eb5fff10c883f42df8037ca13905b231cc86a91f271e"
    )
    changed_evidence = build_candidate_manifest(
        rows,
        **{**kwargs, "evidence_manifest_hash": "sha256:" + "f" * 64},
    )
    assert changed_evidence.build_id == first.build_id
    assert changed_evidence.manifest_hash != first.manifest_hash
    changed_tables = dict(rows.tables)
    changed_place = dict(changed_tables["source_place"][0])
    changed_place["effective_to_utc"] = datetime(
        2026, 11, 2, tzinfo=timezone.utc
    )
    changed_place["is_current"] = False
    current_place = dict(
        changed_place,
        source_place_version_sk="next-version",
        effective_from_utc=changed_place["effective_to_utc"],
        effective_to_utc=None,
        is_current=True,
        attribute_hash="sha256:next",
    )
    changed_tables["source_place"] = (changed_place, current_place)
    changed_scd2 = build_candidate_manifest(
        PreparedSilverRows(changed_tables), **kwargs
    )
    assert changed_scd2.build_id == first.build_id
    assert changed_scd2.manifest_hash != first.manifest_hash
    plan = dry_run_write_plan(first)
    assert plan.writes_authorized is False
    assert plan.row_counts["review"] == 1
    assert not hasattr(plan, "execute")


def test_manifest_requires_explicit_snapshot_and_bronze_pins():
    _, rows = fixture_rows()
    with pytest.raises(ValueError, match="pins"):
        build_candidate_manifest(
            rows,
            bronze_objects=[],
            enrichment_snapshots=[],
            taxonomy_artifact_fingerprint="a",
            taxonomy_mapping_fingerprint="b",
            taxonomy_approval_record={},
            evidence_manifest_hash="c",
        )


def test_manifest_rejects_incomplete_snapshots_and_stale_approval():
    _, rows = fixture_rows()
    approval_record = json.loads(open(APPROVAL, encoding="utf-8").read())
    common = dict(
        bronze_objects=[BronzeObjectPin("s3://bronze/a.parquet", "sha256:" + "a" * 64)],
        taxonomy_artifact_fingerprint=approval_record["approved_artifact_fingerprint"],
        taxonomy_mapping_fingerprint=approval_record["approved_mapping_fingerprint"],
        taxonomy_approval_record=approval_record,
        evidence_manifest_hash="sha256:" + "e" * 64,
    )
    with pytest.raises(ValueError, match="snapshot set"):
        build_candidate_manifest(
            rows,
            enrichment_snapshots=[SnapshotPin("review_sentiment", "1")],
            **common,
        )
    stale = deepcopy(approval_record)
    stale["approved_mapping_fingerprint"] = "sha256:stale"
    with pytest.raises(ValueError, match="approval binding"):
        build_candidate_manifest(
            rows,
            enrichment_snapshots=[
                SnapshotPin("review_sentiment", "1"),
                SnapshotPin("review_aspect_sentiment", "2"),
                SnapshotPin("review_enrichment_run", "3"),
            ],
            **{**common, "taxonomy_approval_record": stale},
        )


def candidate_fixture():
    _, rows = fixture_rows()
    approval = json.loads(open(APPROVAL, encoding="utf-8").read())
    manifest = build_candidate_manifest(
        rows,
        bronze_objects=[BronzeObjectPin("s3://bronze/a.parquet", "sha256:" + "a" * 64)],
        enrichment_snapshots=[
            SnapshotPin("review_sentiment", "1"),
            SnapshotPin("review_aspect_sentiment", "2"),
            SnapshotPin("review_enrichment_run", "3"),
        ],
        taxonomy_artifact_fingerprint=approval["approved_artifact_fingerprint"],
        taxonomy_mapping_fingerprint=approval["approved_mapping_fingerprint"],
        taxonomy_approval_record=approval,
        evidence_manifest_hash="sha256:" + "e" * 64,
    )
    return rows, manifest


class MockIceberg:
    def __init__(self, fail_at=None):
        self.fail_at = fail_at
        self.commits = {}
        self.commit_calls = []

    def commit_table(self, table, rows, *, build_id):
        self.commit_calls.append(table)
        if table == self.fail_at:
            raise RuntimeError("simulated commit failure")
        self.commits.setdefault(table, len(self.commits) + 100)
        return self.commits[table]

    def verify_snapshot(
        self,
        table,
        snapshot_id,
        *,
        build_id,
        row_count,
        payload_hash,
        rows=None,
    ):
        return self.commits.get(table) == snapshot_id


class FakeType:
    def __init__(self, name):
        self.name = name

    def simpleString(self):
        return self.name


class FakeField:
    def __init__(self, name, kind, nullable=True):
        self.name = name
        self.dataType = FakeType(kind)
        self.nullable = nullable


class FakeSchema:
    def __init__(self, *fields):
        self.fields = fields


def test_spark_double_normalization_preserves_business_rows_and_nulls():
    schema = FakeSchema(
        FakeField("rating_observation_sk", "string", False),
        FakeField("rating", "double"),
    )
    integer = {"rating_observation_sk": "r1", "rating": 4}
    floating = {"rating_observation_sk": "r2", "rating": 4.5}
    missing = {"rating_observation_sk": "r3", "rating": None}
    normalized = normalize_rows_for_spark(
        "place_rating_observation", (integer, floating, missing), schema
    )
    assert [row["rating"] for row in normalized] == [4.0, 4.5, None]
    assert integer["rating"] == 4
    for invalid in ("4", True, float("nan"), float("inf")):
        with pytest.raises(CandidateWriteError, match="Spark double"):
            normalize_rows_for_spark(
                "place_rating_observation",
                ({"rating_observation_sk": "bad", "rating": invalid},),
                schema,
            )


def test_resume_verifies_exact_snapshots_and_skips_committed_tables():
    rows, manifest = candidate_fixture()
    validated = validate_candidate(plan_candidate(rows, manifest))
    adapter = MockIceberg()
    expected = {
        "source_record": 9160519835655521863,
        "source_place": 8599994655443037153,
        "source_record_place": 4655644343227709939,
    }
    adapter.commits.update(expected)
    resumed = prepare_resume(validated, adapter, expected)
    assert resumed.state == CandidateState.WRITING
    assert resumed.snapshot_ids == expected
    committed = commit_candidate(
        resumed,
        adapter,
        authorization=WriteAuthorization(allow_candidate_writes=True),
    )
    assert set(committed.snapshot_ids) == set(SILVER_TABLES)
    assert all(
        adapter.commits[table] == snapshot for table, snapshot in expected.items()
    )
    assert not set(expected) & set(adapter.commit_calls)


def test_resume_rejects_unknown_or_mismatched_snapshot():
    rows, manifest = candidate_fixture()
    validated = validate_candidate(plan_candidate(rows, manifest))
    adapter = MockIceberg()
    adapter.commits["source_record"] = 123
    with pytest.raises(CandidateWriteError, match="mismatch"):
        prepare_resume(validated, adapter, {"source_record": 999})
    with pytest.raises(CandidateWriteError, match="proper table subset"):
        prepare_resume(validated, adapter, {"unknown": 123})


def test_resume_failure_preserves_verified_snapshot_map():
    rows, manifest = candidate_fixture()
    validated = validate_candidate(plan_candidate(rows, manifest))
    adapter = MockIceberg(fail_at="place_rating_observation")
    existing = {
        "source_record": 9160519835655521863,
        "source_place": 8599994655443037153,
        "source_record_place": 4655644343227709939,
    }
    adapter.commits.update(existing)
    resumed = prepare_resume(validated, adapter, existing)
    with pytest.raises(PartialCommitError) as failure:
        commit_candidate(
            resumed,
            adapter,
            authorization=WriteAuthorization(allow_candidate_writes=True),
        )
    assert failure.value.build.snapshot_ids == existing
    assert not set(existing) & set(adapter.commit_calls)


def test_candidate_state_machine_retries_partial_commit_without_rewriting():
    rows, manifest = candidate_fixture()
    validated = validate_candidate(plan_candidate(rows, manifest))
    assert validated.state == CandidateState.VALIDATED
    adapter = MockIceberg(fail_at="review")
    with pytest.raises(PartialCommitError) as failure:
        commit_candidate(
            validated,
            adapter,
            authorization=WriteAuthorization(allow_candidate_writes=True),
        )
    partial = failure.value.build
    committed_before_retry = dict(partial.snapshot_ids)
    cleanup = plan_orphan_cleanup(partial, protected_snapshot_ids={})
    assert {(item.table, item.snapshot_id) for item in cleanup} == set(
        committed_before_retry.items()
    )
    adapter.fail_at = None
    committed = commit_candidate(
        partial,
        adapter,
        authorization=WriteAuthorization(allow_candidate_writes=True),
    )
    assert all(
        adapter.commits[name] == snapshot
        for name, snapshot in committed_before_retry.items()
    )
    verified = verify_candidate(committed, adapter)
    ready, ready_manifest = mark_ready(verified)
    assert ready.state == CandidateState.READY
    assert ready_manifest.table_snapshots == committed.snapshot_ids


def test_candidate_is_no_write_by_default_and_snapshot_mismatch_fails():
    rows, manifest = candidate_fixture()
    validated = validate_candidate(plan_candidate(rows, manifest))
    adapter = MockIceberg()
    with pytest.raises(CandidateWriteError, match="explicit authorization"):
        commit_candidate(validated, adapter)
    assert adapter.commits == {}
    committed = commit_candidate(
        validated,
        adapter,
        authorization=WriteAuthorization(allow_candidate_writes=True),
    )
    adapter.commits["review"] = -1
    with pytest.raises(CandidateWriteError, match="snapshot mismatch"):
        verify_candidate(committed, adapter)
