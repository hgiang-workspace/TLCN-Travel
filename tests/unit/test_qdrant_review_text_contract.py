from test_qdrant_indexing import FakeEmbedder, _aspect, _review

from travel_intelligence.qdrant.indexing import build_aspect_points


def test_review_basis_preserves_identity_and_is_idempotent():
    row = {**_aspect(), "text_basis": "review"}
    parent = {**_review(), "review_text": "Full review text"}
    kwargs = {
        "generation": "fixed-generation",
        "reviews_by_id": {"rs-1": parent},
    }
    first = build_aspect_points([row], FakeEmbedder(), **kwargs)
    second = build_aspect_points([row], FakeEmbedder(), **kwargs)
    assert first == second
    assert len({point[0] for point in first}) == len(first)
    payload = first[0][2]
    assert payload["aspect_sentiment_id"] == "as-1"
    assert payload["text_basis"] == "review"
    assert payload["embedding_model_provenance"] == "LOCAL_ARTIFACT_CONTENT"
    assert payload["embedding_declared_revision_verified"] is False
    assert payload["chunk_text"] == "Full review text"
    assert not any(key.startswith("segment_") for key in payload)
    assert "sentence_index" not in payload
    assert "aspect_negated" not in payload
