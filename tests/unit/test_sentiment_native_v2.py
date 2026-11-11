from __future__ import annotations

import json
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from travel_intelligence.ingestion.bronze_read import (
    BronzeObjectPin,
    BronzeSnapshotReader,
)
from travel_intelligence.sentiment.enrichment import (
    AspectSegmenter,
    SentimentPrediction,
)
from travel_intelligence.sentiment.native_v2 import (
    assemble_native_occurrences,
    assemble_native_review_inputs,
    attach_native_enrichment_to_candidate,
    enrichment_generation_id,
    native_preprocessing_contract,
    native_silver_enrichment_rows,
    result_fingerprint,
    run_native_enrichment,
)
from travel_intelligence.silver.candidate_writer import normalize_rows_for_spark
from travel_intelligence.silver.tripadvisor_v2 import (
    SILVER_TABLES,
    PreparedSilverRows,
)


class MemoryStore:
    def __init__(self, values):
        self.values = values

    def get(self, key):
        return self.values.get(key)


class Tokenizer:
    def encode(self, text, *, add_special_tokens, truncation):
        return list(range(len(text.split())))

    def num_special_tokens_to_add(self, pair=False):
        return 2

    def decode(self, token_ids, skip_special_tokens=True):
        return " ".join(f"token-{value}" for value in token_ids)


class Classifier:
    model_id = "test-visobert"
    model_fingerprint = "sha256:model"
    max_length = 256
    tokenizer = Tokenizer()

    def predict(self, texts):
        return tuple(
            SentimentPrediction(
                "negative" if "chậm" in text else "positive",
                0.8,
                (0.8, 0.1, 0.1) if "chậm" in text else (0.1, 0.1, 0.8),
            )
            for text in texts
        )


def segmenter():
    pipeline = {
        "text": {"use_underthesea": False},
        "segmentation": {
            "strategy": "hybrid",
            "window_before": 6,
            "window_after": 6,
            "max_aspects_per_sentence": 6,
            "min_segment_len": 3,
            "dedupe_by_hash": True,
        },
        "negation": {"strategy": "preserve_for_model", "window_tokens": 3},
    }
    keywords = {
        "matching": {"lowercase": True, "word_boundary": True},
        "aspects": {
            "food": ["món ăn", "ngon"],
            "service": ["phục vụ"],
            "ambiance": ["không gian", "đẹp"],
            "cleanliness": ["sạch"],
            "price": ["giá"],
            "location": ["vị trí"],
            "speed": ["chậm"],
        },
    }
    return AspectSegmenter(pipeline, keywords)


def occurrence_reader():
    payload = {
        "entity_name": "Place",
        "reviews": [
            {"detail_review": "Món ăn ngon, không gian đẹp."},
            {"detail_review": "Phục vụ chậm."},
        ],
    }
    payload_json = json.dumps(payload, ensure_ascii=False)
    table = pa.Table.from_pylist(
        [
            {
                "source_id": "tripadvisor",
                "batch_id": "batch-1",
                "source_row_index": 0,
                "payload_json": payload_json,
                "payload_hash": "sha256:payload",
                "source_record_id": "record-1",
                "source_uri": "https://example.test/place",
            }
        ]
    )
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink)
    parquet = sink.getvalue().to_pybytes()
    import hashlib

    def digest(value):
        return "sha256:" + hashlib.sha256(value).hexdigest()

    manifest = json.dumps(
        {
            "status": "success",
            "contract_version": "bronze-contract-v2",
            "schema_version": "bronze-v2",
            "source_id": "tripadvisor",
            "batch_id": "batch-1",
            "parquet_key": "data.parquet",
            "row_count": 1,
            "nested_review_count": 2,
            "payload_hashes": ["sha256:payload"],
        }
    ).encode()
    pin = BronzeObjectPin(
        "manifest.json", digest(manifest), "data.parquet", digest(parquet)
    )
    return BronzeSnapshotReader(
        MemoryStore({"manifest.json": manifest, "data.parquet": parquet})
    ), pin


def test_native_occurrence_assembly_is_bronze_only_and_deterministic():
    reader, pin = occurrence_reader()
    first = assemble_native_occurrences(reader, (pin,))
    second = assemble_native_occurrences(reader, (pin,))
    assert first == second
    assert len(first) == 2
    assert first[0].review_id != first[1].review_id
    assert first[0].source_record_sk == first[1].source_record_sk


def test_preprocessing_and_generation_identity_are_input_only():
    contract = native_preprocessing_contract()
    first = enrichment_generation_id(
        model_id="model",
        model_fingerprint="model-fp",
        model_artifact_fingerprint="artifact-fp",
        config_fingerprint="config-fp",
        preprocessing_fingerprint=contract.fingerprint,
        taxonomy_mapping_fingerprint="taxonomy-fp",
    )
    second = enrichment_generation_id(
        model_id="model",
        model_fingerprint="model-fp",
        model_artifact_fingerprint="artifact-fp",
        config_fingerprint="config-fp",
        preprocessing_fingerprint=contract.fingerprint,
        taxonomy_mapping_fingerprint="taxonomy-fp",
    )
    changed = enrichment_generation_id(
        model_id="model",
        model_fingerprint="model-fp",
        model_artifact_fingerprint="changed",
        config_fingerprint="config-fp",
        preprocessing_fingerprint=contract.fingerprint,
        taxonomy_mapping_fingerprint="taxonomy-fp",
    )
    assert first == second
    assert changed != first
    assert contract.casing.startswith("preserve")


def test_model_artifact_fingerprint_ignores_mutable_cache(tmp_path):
    from travel_intelligence.sentiment.native_v2 import model_artifact_fingerprint

    (tmp_path / "config.json").write_text("{}")
    cache = tmp_path / ".cache"
    cache.mkdir()
    (cache / "download.lock").write_text("first")
    first = model_artifact_fingerprint(tmp_path)
    (cache / "download.lock").write_text("changed")
    assert model_artifact_fingerprint(tmp_path) == first
    (tmp_path / "config.json").write_text('{"changed":true}')
    assert model_artifact_fingerprint(tmp_path) != first


def test_native_inference_g4_and_repeatability():
    reader, pin = occurrence_reader()
    occurrences = assemble_native_occurrences(reader, (pin,))
    kwargs = {
        "config_fingerprint": "sha256:config",
        "processing_run_id": "run-1",
        "processed_at": datetime(2026, 11, 6, tzinfo=timezone.utc),
        "model_artifact_hash": "sha256:artifact",
        "taxonomy_path": (
            "configs/enrichment/sentiment/taxonomy_mapping_v1.1.0.json"
        ),
    }
    first = run_native_enrichment(
        occurrences, Classifier(), segmenter(), **kwargs
    )
    second = run_native_enrichment(
        occurrences, Classifier(), segmenter(), **kwargs
    )
    assert result_fingerprint(first) == result_fingerprint(second)
    assert len(first.review_sentiments) == 2
    keys = [(row.review_sk, row.aspect_code) for row in first.aspect_sentiments]
    assert len(keys) == len(set(keys))
    assert all(0 <= row.confidence <= 1 for row in first.review_sentiments)
    assert all(row.mention_count >= 1 for row in first.aspect_sentiments)
    assert all(row.aspect_sentiment_id for row in first.aspect_sentiments)


def test_native_result_projects_to_existing_candidate_writer_contract():
    reader, pin = occurrence_reader()
    inputs = assemble_native_review_inputs(reader, (pin,))
    result = run_native_enrichment(
        tuple(item.occurrence for item in inputs),
        Classifier(),
        segmenter(),
        config_fingerprint="sha256:config",
        processing_run_id="run-1",
        processed_at=datetime(2026, 11, 6, tzinfo=timezone.utc),
        model_artifact_hash="sha256:artifact",
        taxonomy_path=(
            "configs/enrichment/sentiment/taxonomy_mapping_v1.1.0.json"
        ),
    )
    source_sk = inputs[0].occurrence.source_record_sk
    rows = native_silver_enrichment_rows(
        result,
        inputs,
        build_id="sha256:" + "1" * 64,
        source_record_place={source_sk: "place-1"},
    )
    assert set(rows) == {"review", "review_sentiment", "review_aspect_sentiment"}
    assert all("review_sentiment_id" in row for row in rows["review_sentiment"])
    assert all(
        "legacy_review_sentiment_id" not in row
        for row in rows["review_sentiment"]
    )
    assert all(
        "aspect_sentiment_id" in row for row in rows["review_aspect_sentiment"]
    )
    base = {table: () for table in SILVER_TABLES}
    base["source_record"] = ({"source_record_sk": source_sk},)
    candidate = attach_native_enrichment_to_candidate(
        PreparedSilverRows(base), rows
    )
    assert len(candidate.tables["review"]) == 2


def test_writer_maps_generic_ids_only_when_physical_schema_is_legacy():
    class Kind:
        def simpleString(self):
            return "string"

    class Field:
        def __init__(self, name):
            self.name = name
            self.dataType = Kind()
            self.nullable = False

    class Schema:
        fields = (Field("legacy_review_sentiment_id"),)

    rows = normalize_rows_for_spark(
        "review_sentiment", ({"review_sentiment_id": "native-1"},), Schema()
    )
    assert rows == ({"legacy_review_sentiment_id": "native-1"},)


def test_native_timestamp_must_be_aware():
    reader, pin = occurrence_reader()
    with pytest.raises(ValueError, match="UTC-aware"):
        run_native_enrichment(
            assemble_native_occurrences(reader, (pin,)),
            Classifier(),
            segmenter(),
            config_fingerprint="config",
            processing_run_id="run",
            processed_at=datetime(2026, 11, 6),
            model_artifact_hash="artifact",
            taxonomy_path=(
                "configs/enrichment/sentiment/taxonomy_mapping_v1.1.0.json"
            ),
        )
