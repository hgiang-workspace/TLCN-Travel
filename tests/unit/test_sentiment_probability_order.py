from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from travel_intelligence.sentiment.enrichment import (
    TextChunk,
    ViSoBERTClassifier,
    _aggregate_predictions,
)


@pytest.mark.parametrize(
    ("raw", "label"),
    [([0.01, 0.98, 0.01], "positive"), ([0.01, 0.01, 0.98], "neutral")],
)
def test_checkpoint_order_survives_review_aggregation(raw, label):
    class Probabilities:
        def detach(self):
            return self

        def cpu(self):
            return self

        def tolist(self):
            return [raw]

    classifier = object.__new__(ViSoBERTClassifier)
    classifier.batch_size = 1
    classifier.max_length = 256
    classifier.device = "cpu"
    classifier.label_map = {0: "negative", 1: "positive", 2: "neutral"}
    classifier.tokenizer = lambda *args, **kwargs: {}
    classifier.model = lambda **kwargs: SimpleNamespace(
        logits=SimpleNamespace(ndim=2, shape=(1, 3))
    )
    classifier.torch = SimpleNamespace(
        inference_mode=nullcontext,
        softmax=lambda *args, **kwargs: Probabilities(),
    )
    predictions = classifier.predict(["sample"])
    assert predictions[0].label == label
    result = _aggregate_predictions(predictions, [TextChunk(0, "sample", 0, 1)])
    assert result.label == label
    assert result.confidence == pytest.approx(0.98)
