from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from travel_intelligence.sentiment.reuse import (
    PREPROCESSING_PROVENANCE,
    TAXONOMY_PROVENANCE,
    EnrichmentRun,
    LegacyAspectSegment,
    LegacySentiment,
    ReasonCode,
    TaxonomyArtifact,
    aggregate_aspects,
    bronze_review,
    bronze_review_identity,
    exclusion,
    map_taxonomy_label,
    match_legacy_predictions,
    select_generation,
    taxonomy_artifact_fingerprint,
    validate_preprocessing,
)


def review():
    return bronze_review(
        "tripadvisor", "batch-2026-10-24", 17, 3, "Món ăn ngon."
    )


def prediction(**overrides):
    item = review()
    values = {
        "review_sentiment_id": "sentiment-1",
        "review_id": item.identity.review_id,
        "source_record_sk": item.identity.source_record_sk,
        "source_id": item.identity.source_id,
        "batch_id": item.identity.batch_id,
        "source_row_index": item.identity.source_row_index,
        "review_text_hash": item.review_text_hash,
        "sentiment_label": "positive",
        "confidence": 0.9,
        "model_id": "visobert",
        "model_fingerprint": "sha256:model",
        "config_fingerprint": "sha256:config",
        "processing_run_id": "run-1",
        "source_release_id": "release-1",
    }
    values.update(overrides)
    return LegacySentiment(**values)


def run(**overrides):
    values = {
        "processing_run_id": "run-1",
        "source_id": "tripadvisor",
        "source_release_id": "release-1",
        "status": "committed",
        "model_id": "visobert",
        "model_fingerprint": "sha256:model",
        "config_fingerprint": "sha256:config",
        "expected_review_count": 1,
        "actual_review_count": 1,
        "expected_aspect_count": 2,
        "actual_aspect_count": 2,
        "review_snapshot_id": "snapshot-review",
        "aspect_snapshot_id": "snapshot-aspect",
        "started_at": datetime(2026, 10, 1, tzinfo=timezone.utc),
        "finished_at": datetime(2026, 10, 1, 0, 1, tzinfo=timezone.utc),
    }
    values.update(overrides)
    return EnrichmentRun(**values)


def matched(*predictions):
    return match_legacy_predictions([review()], predictions)[0]


def selected():
    return select_generation(matched(prediction()), [run()])


def segment(**overrides):
    parent = prediction()
    values = {
        "aspect_sentiment_id": "aspect-1",
        "review_sentiment_id": parent.review_sentiment_id,
        "review_id": parent.review_id,
        "source_record_sk": parent.source_record_sk,
        "aspect": "food-v1",
        "sentiment_label": "positive",
        "confidence": 0.8,
        "segment_text_hash": "sha256:bbb",
        "segment_ordinal": 1,
        "processing_run_id": parent.processing_run_id,
        "model_id": parent.model_id,
        "model_fingerprint": parent.model_fingerprint,
        "config_fingerprint": parent.config_fingerprint,
    }
    values.update(overrides)
    return LegacyAspectSegment(**values)


def taxonomy(*, approved=True, mappings=None):
    values = mappings or {"food-v1": "food"}
    fingerprint = taxonomy_artifact_fingerprint("test-taxonomy", values)
    return (
        TaxonomyArtifact(
            "test-taxonomy", values, fingerprint, approved_for_publication=approved
        ),
        fingerprint,
    )


def reasons(items):
    return {item.reason_code for item in items}


def test_identity_golden_vector_and_rerun_determinism():
    first = bronze_review_identity("tripadvisor", "batch-2026-10-24", 17, 3)
    second = bronze_review_identity("tripadvisor", "batch-2026-10-24", 17, 3)
    assert first == second
    assert first.source_record_sk == (
        "sha256:123e64e0389aed83dac321d299f57171478aa506f8c9f001f11527fb431c9f7c"
    )
    assert first.review_id == (
        "sha256:5981d56f0b3407b1fe5417c920c2d4df4d3d8b7e33e64d807cd171871d99e194"
    )
    assert bronze_review_identity("tripadvisor", "batch-2026-10-24", 17, 4) != first


@pytest.mark.parametrize(
    "source_row_index, review_ordinal, error",
    [(-1, 0, ValueError), (0, -1, ValueError), (True, 0, TypeError)],
)
def test_identity_rejects_malformed_ordinals(source_row_index, review_ordinal, error):
    with pytest.raises(error):
        bronze_review_identity(
            "tripadvisor", "batch", source_row_index, review_ordinal
        )


def test_matching_is_exact_reports_missing_hash_and_duplicate():
    item = review()
    assert reasons(match_legacy_predictions([item], [])[0].exclusions) == {
        ReasonCode.PREDICTION_MISSING
    }
    mismatch = prediction(review_text_hash="sha256:other")
    assert reasons(match_legacy_predictions([item], [mismatch])[0].exclusions) == {
        ReasonCode.TEXT_HASH_MISMATCH
    }
    duplicate = prediction()
    result = match_legacy_predictions([item], [duplicate, duplicate])[0]
    assert result.candidates == ()
    assert ReasonCode.PREDICTION_DUPLICATE in reasons(result.exclusions)


def test_matching_does_not_use_row_order_or_fuzzy_fields():
    wrong = prediction(source_row_index=18)
    right = prediction(review_sentiment_id="sentiment-right")
    first = match_legacy_predictions([review()], [wrong, right])[0]
    second = match_legacy_predictions([review()], [right, wrong])[0]
    assert first == second
    assert [row.review_sentiment_id for row in first.candidates] == ["sentiment-right"]


def test_g1_excludes_noncommitted_before_latest_ranking():
    old = prediction(review_sentiment_id="old", processing_run_id="old")
    partial = prediction(review_sentiment_id="partial", processing_run_id="partial")
    old_run = run(
        processing_run_id="old",
        finished_at=datetime(2026, 1, 1),
        started_at=datetime(2026, 1, 1),
    )
    partial_run = run(
        processing_run_id="partial",
        status="partial",
        finished_at=datetime(2027, 1, 1),
        started_at=datetime(2027, 1, 1),
    )
    result = select_generation(matched(old, partial), [partial_run, old_run])
    assert result.selected == old
    assert ReasonCode.RUN_NOT_COMMITTED in reasons(result.exclusions)


def test_g1_ranking_uses_every_tie_break_in_contract():
    base = datetime(2026, 1, 1)
    candidates = [
        prediction(review_sentiment_id="z", processing_run_id="run-a"),
        prediction(review_sentiment_id="a", processing_run_id="run-z"),
    ]
    runs = [
        run(processing_run_id="run-a", started_at=base, finished_at=base),
        run(processing_run_id="run-z", started_at=base, finished_at=base),
    ]
    result = select_generation(matched(*reversed(candidates)), reversed(runs))
    assert result.selected.review_sentiment_id == "a"
    newer = prediction(review_sentiment_id="new", processing_run_id="new")
    newer_run = run(
        processing_run_id="new",
        started_at=base - timedelta(days=1),
        finished_at=base + timedelta(seconds=1),
    )
    latest = select_generation(matched(*candidates, newer), [*runs, newer_run])
    assert latest.selected == newer


def test_g1_uses_started_at_then_prediction_id_when_higher_keys_tie():
    finished = datetime(2026, 1, 2)
    earlier = prediction(review_sentiment_id="z", processing_run_id="earlier")
    later = prediction(review_sentiment_id="a", processing_run_id="later")
    result = select_generation(
        matched(earlier, later),
        [
            run(
                processing_run_id="earlier",
                started_at=datetime(2026, 1, 1),
                finished_at=finished,
            ),
            run(
                processing_run_id="later",
                started_at=datetime(2026, 1, 1, 1),
                finished_at=finished,
            ),
        ],
    )
    assert result.selected == later

    low = prediction(review_sentiment_id="a")
    high = prediction(review_sentiment_id="z")
    by_prediction_id = select_generation(matched(low, high), [run()])
    assert by_prediction_id.selected == high


@pytest.mark.parametrize(
    "run_override, expected",
    [
        ({"finished_at": None}, ReasonCode.GENERATION_TIMESTAMP_MISSING),
        ({"actual_review_count": 0}, ReasonCode.RUN_COUNT_MISMATCH),
        ({"review_snapshot_id": None}, ReasonCode.RUN_SNAPSHOT_MISSING),
        ({"model_fingerprint": "other"}, ReasonCode.RUN_METADATA_MISMATCH),
    ],
)
def test_g1_invalid_run_metadata_is_excluded(run_override, expected):
    result = select_generation(matched(prediction()), [run(**run_override)])
    assert result.selected is None
    assert expected in reasons(result.exclusions)


def test_g1_duplicate_ledger_and_repeated_execution_are_deterministic():
    match = matched(prediction())
    duplicate_run = run()
    first = select_generation(match, [duplicate_run, duplicate_run])
    second = select_generation(match, [duplicate_run, duplicate_run])
    assert first == second
    assert first.selected is None
    assert ReasonCode.RUN_LEDGER_AMBIGUOUS in reasons(first.exclusions)


def test_g2_provenance_is_never_historical_and_validates_fingerprints():
    valid = validate_preprocessing(
        subject_id="review-1",
        legacy_config_fingerprint="sha256:config",
        current_config_fingerprint="sha256:config",
        code_commit="abc123",
        artifacts={"pipeline.yaml": "sha256:file"},
    )
    assert valid.compatible
    assert valid.provenance == PREPROCESSING_PROVENANCE
    assert valid.historical_preprocessing_verified is False
    mismatch = validate_preprocessing(
        subject_id="review-1",
        legacy_config_fingerprint="sha256:old",
        current_config_fingerprint="sha256:new",
        code_commit="abc123",
        artifacts={"pipeline.yaml": "sha256:file"},
    )
    assert not mismatch.compatible
    assert ReasonCode.PREPROCESSING_INCOMPATIBLE in reasons(mismatch.exclusions)
    missing = validate_preprocessing(
        subject_id="review-1",
        legacy_config_fingerprint=None,
        current_config_fingerprint=None,
        code_commit=None,
        artifacts={},
    )
    assert ReasonCode.PREPROCESSING_METADATA_MISSING in reasons(missing.exclusions)


def test_g3_requires_exact_pinned_artifact_and_preserves_labels():
    artifact, fingerprint = taxonomy(approved=False)
    result = map_taxonomy_label(
        "food-v1", artifact, expected_fingerprint=fingerprint
    )
    assert result.original_label == "food-v1"
    assert result.mapped_label == "food"
    assert result.provenance == TAXONOMY_PROVENANCE
    assert result.historical_taxonomy_verified is False
    assert result.blocked_for_publication
    assert ReasonCode.TAXONOMY_NOT_APPROVED in reasons(result.exclusions)
    invalid = map_taxonomy_label(
        "food-v1", artifact, expected_fingerprint="sha256:not-pinned"
    )
    assert invalid.mapped_label is None
    assert ReasonCode.TAXONOMY_ARTIFACT_INVALID in reasons(invalid.exclusions)


def test_g3_unmapped_and_ambiguous_labels_are_reported():
    artifact, fingerprint = taxonomy(mappings={"food-v1": ("food", "service")})
    ambiguous = map_taxonomy_label(
        "food-v1", artifact, expected_fingerprint=fingerprint
    )
    assert ReasonCode.TAXONOMY_AMBIGUOUS in reasons(ambiguous.exclusions)
    artifact, fingerprint = taxonomy(mappings={"service-v1": "service"})
    unmapped = map_taxonomy_label(
        "food-v1", artifact, expected_fingerprint=fingerprint
    )
    assert ReasonCode.TAXONOMY_UNMAPPED in reasons(unmapped.exclusions)


def test_g4_mixed_labels_and_ties_use_exact_order_and_preserve_segments():
    artifact, fingerprint = taxonomy()
    segments = [
        segment(
            aspect_sentiment_id="later-hash",
            sentiment_label="positive",
            confidence=0.9,
            segment_text_hash="sha256:bbb",
            segment_ordinal=0,
        ),
        segment(
            aspect_sentiment_id="winner",
            sentiment_label="negative",
            confidence=0.9,
            segment_text_hash="sha256:aaa",
            segment_ordinal=9,
        ),
        segment(
            aspect_sentiment_id="lower",
            sentiment_label="neutral",
            confidence=0.8,
            segment_text_hash="sha256:000",
        ),
    ]
    first = aggregate_aspects(
        selected(), reversed(segments), artifact,
        expected_taxonomy_fingerprint=fingerprint,
    )
    second = aggregate_aspects(
        selected(), segments, artifact,
        expected_taxonomy_fingerprint=fingerprint,
    )
    assert first == second
    assert len(first.aggregates) == 1
    assert first.aggregates[0].winning_segment.aspect_sentiment_id == "winner"
    assert first.aggregates[0].mention_count == 3
    assert len(first.preserved_segments) == 3


def test_g4_uses_ordinal_then_aspect_id_after_confidence_and_hash():
    artifact, fingerprint = taxonomy()
    same = {
        "confidence": 0.9,
        "segment_text_hash": "sha256:same",
    }
    segments = [
        segment(aspect_sentiment_id="ordinal-high", segment_ordinal=2, **same),
        segment(aspect_sentiment_id="id-z", segment_ordinal=1, **same),
        segment(aspect_sentiment_id="id-a", segment_ordinal=1, **same),
    ]
    result = aggregate_aspects(
        selected(), segments, artifact,
        expected_taxonomy_fingerprint=fingerprint,
    )
    assert result.aggregates[0].winning_segment.aspect_sentiment_id == "id-a"


def test_g4_rejects_orphan_parent_but_preserves_evidence():
    artifact, fingerprint = taxonomy()
    orphan = segment(review_sentiment_id="other-parent")
    result = aggregate_aspects(
        selected(), [orphan], artifact,
        expected_taxonomy_fingerprint=fingerprint,
    )
    assert result.aggregates == ()
    assert result.preserved_segments == (orphan,)
    assert ReasonCode.ORPHAN_ASPECT in reasons(result.exclusions)


@pytest.mark.parametrize("confidence", [None, float("nan"), float("inf"), -0.1, 1.1])
def test_g4_quarantines_invalid_confidence(confidence):
    artifact, fingerprint = taxonomy()
    result = aggregate_aspects(
        selected(), [segment(confidence=confidence)], artifact,
        expected_taxonomy_fingerprint=fingerprint,
    )
    assert result.aggregates == ()
    assert ReasonCode.INVALID_CONFIDENCE in reasons(result.exclusions)
    assert len(result.preserved_segments) == 1


def test_g4_duplicate_segment_identity_quarantines_aspect():
    artifact, fingerprint = taxonomy()
    duplicate = segment()
    result = aggregate_aspects(
        selected(), [duplicate, replace(duplicate, confidence=0.7)], artifact,
        expected_taxonomy_fingerprint=fingerprint,
    )
    assert result.aggregates == ()
    assert ReasonCode.DUPLICATE_SEGMENT_IDENTITY in reasons(result.exclusions)
    assert len(result.preserved_segments) == 2


def test_exclusions_are_stable_order_independent_and_reject_raw_text():
    first = exclusion(
        subject_id="review-1",
        stage="match",
        reason_code=ReasonCode.PREDICTION_MISSING,
        evidence={"b": 2, "a": 1},
    )
    second = exclusion(
        subject_id="review-1",
        stage="match",
        reason_code=ReasonCode.PREDICTION_MISSING,
        evidence={"a": 1, "b": 2},
    )
    assert first == second
    with pytest.raises(ValueError, match="raw text"):
        exclusion(
            subject_id="review-1",
            stage="match",
            reason_code=ReasonCode.PREDICTION_MISSING,
            evidence={"review_text": "sensitive"},
        )


def test_empty_inputs_are_explicit_and_safe():
    assert match_legacy_predictions([], []) == ()
    artifact, fingerprint = taxonomy()
    result = aggregate_aspects(
        select_generation(matched(prediction()), [run()]),
        [],
        artifact,
        expected_taxonomy_fingerprint=fingerprint,
    )
    assert result.aggregates == ()
    assert result.preserved_segments == ()
