from unittest.mock import MagicMock

import pytest

from travel_intelligence.qdrant.silver_v2 import read_inputs
from travel_intelligence.sentiment.contracts import text_hash


class Row(dict):
    def asDict(self, recursive=False):
        return dict(self)


def fixture():
    snapshots = {"review": 11, "review_sentiment": 22, "review_aspect_sentiment": 33}
    rows = {
        "review": [
            Row(
                review_sk="review-1",
                enrichment_generation_id="gen-1",
                review_text="Full review",
                source_record_sk="source-1",
                place_id="place-1",
            )
        ],
        "review_sentiment": [
            Row(
                review_sk="review-1",
                enrichment_generation_id="gen-1",
                legacy_review_sentiment_id="prediction-1",
                input_text_hash=text_hash("Full review"),
            )
        ],
        "review_aspect_sentiment": [
            Row(
                review_sk="review-1",
                enrichment_generation_id="gen-1",
                legacy_aspect_sentiment_id="aspect-1",
                aspect_code="food",
            )
        ],
    }
    frames = {}
    for table in rows:
        frame = MagicMock()
        frame.collect.side_effect = lambda table=table: rows[table]
        frame.count.side_effect = lambda table=table: len(rows[table])
        frame.filter.return_value.limit.return_value.count.return_value = 0
        frames[table] = frame
    spark = MagicMock()
    spark.read.option.return_value = spark.read
    spark.read.format.return_value = spark.read
    spark.read.load.side_effect = lambda table: frames[table.rsplit(".", 1)[1]]
    return spark, snapshots, rows


def test_pinned_inputs_preserve_prediction_ids_and_review_basis():
    spark, snapshots, _ = fixture()
    reviews, aspects = read_inputs(spark, snapshots, "build-1")
    assert reviews[0]["review_sentiment_id"] == "prediction-1"
    assert aspects[0]["aspect_sentiment_id"] == "aspect-1"
    assert aspects[0]["text_basis"] == "review"
    assert aspects[0]["review_text"] == "Full review"
    assert "segment_ordinal" not in aspects[0]
    assert {call.args for call in spark.read.option.call_args_list} == {
        ("snapshot-id", 11),
        ("snapshot-id", 22),
        ("snapshot-id", 33),
    }
    spark.table.assert_not_called()


def test_duplicate_prediction_ids_fail_closed():
    spark, snapshots, rows = fixture()
    rows["review_sentiment"].append(rows["review_sentiment"][0])
    with pytest.raises(ValueError, match="duplicate prediction"):
        read_inputs(spark, snapshots, "build-1")


def test_orphan_aspect_fails_closed():
    spark, snapshots, rows = fixture()
    rows["review_aspect_sentiment"][0]["review_sk"] = "unknown"
    with pytest.raises(ValueError, match="orphan"):
        read_inputs(spark, snapshots, "build-1")


def test_snapshot_ownership_fails_closed():
    spark, snapshots, _ = fixture()
    frame = spark.read.load("travel.silver_v2.review")
    frame.filter.return_value.limit.return_value.count.return_value = 1
    with pytest.raises(ValueError, match="ownership mismatch"):
        read_inputs(spark, snapshots, "wrong-build")


def test_missing_pin_fails_before_read():
    spark, _, _ = fixture()
    with pytest.raises(ValueError, match="three exact"):
        read_inputs(spark, {"review": 11}, "build-1")
    spark.read.load.assert_not_called()
