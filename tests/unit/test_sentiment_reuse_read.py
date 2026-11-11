from __future__ import annotations

import hashlib
import json
from datetime import datetime
from io import BytesIO

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from travel_intelligence.ingestion.bronze_writer import BRONZE_SCHEMA
from travel_intelligence.sentiment.reuse import (
    EnrichmentRun,
    LegacyAspectSegment,
    LegacySentiment,
    TaxonomyArtifact,
    bronze_review,
    taxonomy_artifact_fingerprint,
)
from travel_intelligence.sentiment.reuse_read import (
    BronzeObjectPin,
    BronzeSnapshotReader,
    SnapshotConsistencyError,
    TrinoSnapshotReader,
    reconcile_reuse,
)


class MemoryStore:
    def __init__(self, values):
        self.values = values

    def get(self, key):
        return self.values.get(key)

    def put(self, key, data, content_type):
        raise AssertionError("read-only adapter attempted a write")


def sha(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def bronze_fixture():
    payload = json.dumps({"reviews": [{"detail_review": "Món ăn ngon."}]})
    table = pa.Table.from_pylist(
        [
            {
                "source_id": "tripadvisor",
                "record_type": "place",
                "source_record_id": "record-1",
                "source_uri": "https://example.test/1",
                "batch_id": "batch-1",
                "ingested_at": datetime(2026, 1, 1),
                "source_collected_at_raw": None,
                "source_file": "fixture.json",
                "payload_hash": "sha256:payload",
                "payload_json": payload,
                "source_row_index": 0,
            }
        ],
        schema=BRONZE_SCHEMA,
    )
    output = BytesIO()
    pq.write_table(table, output)
    parquet = output.getvalue()
    manifest = json.dumps(
        {
            "source_id": "tripadvisor",
            "batch_id": "batch-1",
            "status": "success",
            "contract_version": "bronze-contract-v2",
            "schema_version": "bronze-v2",
            "row_count": 1,
            "nested_review_count": 1,
            "parquet_key": "bronze/batch.parquet",
        },
        sort_keys=True,
    ).encode()
    pin = BronzeObjectPin(
        "bronze/manifest.json",
        sha(manifest),
        "bronze/batch.parquet",
        sha(parquet),
    )
    return MemoryStore(
        {"bronze/manifest.json": manifest, "bronze/batch.parquet": parquet}
    ), pin


class FakeDatabase:
    def __init__(self, rows, *, snapshot_exists=True):
        self.rows = rows
        self.snapshot_exists = snapshot_exists
        self.calls = []

    def fetch_all(self, sql, parameters=()):
        self.calls.append((sql, parameters))
        if "$snapshots" in sql:
            return [{"snapshot_id": parameters[0]}] if self.snapshot_exists else []
        if "count(*)" in sql:
            return [{"row_count": len(self.rows)}]
        last_key, limit = parameters[1], parameters[2]
        key = next(
            name
            for name in (
                "review_sentiment_id",
                "aspect_sentiment_id",
                "processing_run_id",
            )
            if f"ORDER BY {name}" in sql
        )
        eligible = sorted(
            (row for row in self.rows if str(row[key]) > last_key),
            key=lambda row: str(row[key]),
        )
        return eligible[:limit]


def sentiment_row(identifier="sentiment-1"):
    item = bronze_review("tripadvisor", "batch-1", 0, 0, "Món ăn ngon.")
    return {
        "review_sentiment_id": identifier,
        "review_id": item.identity.review_id,
        "source_record_sk": item.identity.source_record_sk,
        "source_id": "tripadvisor",
        "batch_id": "batch-1",
        "source_row_index": 0,
        "review_text_hash": item.review_text_hash,
        "sentiment_label": "positive",
        "confidence": 0.9,
        "model_id": "visobert",
        "model_fingerprint": "sha256:model",
        "config_fingerprint": "sha256:config",
        "processing_run_id": "run-1",
        "source_release_id": "release-1",
    }


def enrichment_run():
    return EnrichmentRun(
        "run-1",
        "tripadvisor",
        "release-1",
        "committed",
        "visobert",
        "sha256:model",
        "sha256:config",
        1,
        1,
        1,
        1,
        "review-snapshot",
        "aspect-snapshot",
        datetime(2026, 1, 1),
        datetime(2026, 1, 2),
    )


def aspect_row(parent):
    return LegacyAspectSegment(
        "aspect-1",
        parent.review_sentiment_id,
        parent.review_id,
        parent.source_record_sk,
        "food-v1",
        "positive",
        0.8,
        "sha256:segment",
        0,
        parent.processing_run_id,
        parent.model_id,
        parent.model_fingerprint,
        parent.config_fingerprint,
    )


def test_bronze_adapter_requires_hash_pins_and_reconciles_counts():
    store, pin = bronze_fixture()
    reader = BronzeSnapshotReader(store)
    assert len(reader.verify([pin])) == 2
    reviews = list(reader.reviews([pin]))
    assert len(reviews) == 1
    assert reviews[0] == bronze_review(
        "tripadvisor", "batch-1", 0, 0, "Món ăn ngon."
    )
    with pytest.raises(SnapshotConsistencyError, match="hash mismatch"):
        bad_pin = pin.__class__(
            pin.manifest_key, "bad", pin.parquet_key, pin.parquet_sha256
        )
        list(reader.reviews([bad_pin]))


def test_bronze_reader_source_allowlist_defaults_closed_and_can_be_extended():
    output = BytesIO()
    pq.write_table(pa.Table.from_pylist([], schema=BRONZE_SCHEMA), output)
    parquet = output.getvalue()
    manifest = json.dumps(
        {
            "source_id": "foody",
            "batch_id": "batch-foody",
            "status": "success",
            "contract_version": "bronze-contract-v2",
            "schema_version": "bronze-v2",
            "row_count": 0,
            "nested_review_count": 0,
            "payload_hashes": [],
            "parquet_key": "bronze/foody.parquet",
        },
        sort_keys=True,
    ).encode()
    pin = BronzeObjectPin(
        "bronze/foody.json",
        sha(manifest),
        "bronze/foody.parquet",
        sha(parquet),
    )
    store = MemoryStore(
        {"bronze/foody.json": manifest, "bronze/foody.parquet": parquet}
    )
    with pytest.raises(SnapshotConsistencyError, match="ineligible"):
        BronzeSnapshotReader(store).verify((pin,))
    assert BronzeSnapshotReader(
        store, allowed_sources=("foody",)
    ).verify((pin,))


def test_trino_adapter_verifies_snapshot_and_pages_without_latest_fallback():
    with pytest.raises(RuntimeError, match="RETIRED"):
        TrinoSnapshotReader(FakeDatabase([]))


def test_trino_adapter_fails_closed_for_deleted_snapshot_and_bad_table():
    with pytest.raises(RuntimeError, match="RETIRED"):
        TrinoSnapshotReader(FakeDatabase([]))


def test_trino_adapter_detects_nonmonotonic_pagination():
    with pytest.raises(RuntimeError, match="RETIRED"):
        TrinoSnapshotReader(FakeDatabase([]))


def test_end_to_end_reconciliation_is_deterministic_and_taxonomy_blocked():
    bronze = [bronze_review("tripadvisor", "batch-1", 0, 0, "Món ăn ngon.")]
    parent = LegacySentiment(**sentiment_row())
    mappings = {"food-v1": "food"}
    fingerprint = taxonomy_artifact_fingerprint("taxonomy-test", mappings)
    artifact = TaxonomyArtifact("taxonomy-test", mappings, fingerprint, False)
    kwargs = {
        "bronze_reviews": bronze,
        "sentiments": [parent],
        "aspects": [aspect_row(parent)],
        "runs": [enrichment_run()],
        "taxonomy": artifact,
        "expected_taxonomy_fingerprint": fingerprint,
        "current_config_fingerprint": "sha256:config",
        "code_commit": "commit-1",
        "code_artifacts": {"pipeline.py": "sha256:file"},
    }
    first = reconcile_reuse(**kwargs)
    rerun = {
        **kwargs,
        "bronze_reviews": reversed(bronze),
        "aspects": reversed(kwargs["aspects"]),
    }
    second = reconcile_reuse(
        **rerun
    )
    assert first == second
    assert first.counts.selected_predictions == 1
    assert first.counts.review_aspect_winners == 1
    assert first.blocked_for_publication
    assert first.exclusions_by_reason["TAXONOMY_NOT_APPROVED"] == 1


def test_reconciliation_counts_partial_predictions_without_thresholds():
    item = bronze_review("tripadvisor", "batch-1", 0, 0, "Món ăn ngon.")
    partial = LegacySentiment(**sentiment_row())
    partial_run = enrichment_run().__class__(
        **{**enrichment_run().__dict__, "status": "partial"}
    )
    mappings = {"food-v1": "food"}
    fingerprint = taxonomy_artifact_fingerprint("taxonomy-test", mappings)
    report = reconcile_reuse(
        bronze_reviews=[item],
        sentiments=[partial],
        aspects=[],
        runs=[partial_run],
        taxonomy=TaxonomyArtifact("taxonomy-test", mappings, fingerprint, False),
        expected_taxonomy_fingerprint=fingerprint,
        current_config_fingerprint="sha256:config",
        code_commit="commit-1",
        code_artifacts={"pipeline.py": "sha256:file"},
    )
    assert report.counts.excluded_noncommitted_predictions == 1
    assert report.counts.selected_predictions == 0
