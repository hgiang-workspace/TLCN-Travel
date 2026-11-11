"""Opt-in HTTP tests; query only, never initialize or modify data services."""

import hashlib
import json
import os
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen

import pytest

from travel_intelligence.qdrant.indexing import point_id


@pytest.fixture(scope="module")
def runtime():
    url = os.getenv("SEMANTIC_API_TEST_URL")
    if not url:
        pytest.skip("set SEMANTIC_API_TEST_URL for read-only live HTTP tests")
    ready = os.getenv("SEMANTIC_EXPECT_READY", "1") == "1"
    return url.rstrip("/"), ready


def get(url, path, **params):
    try:
        with urlopen(
            url + path + ("?" + urlencode(params) if params else ""), timeout=30
        ) as response:
            return response.status, json.loads(response.read())
    except HTTPError as error:
        return error.code, json.loads(error.read())


def test_live_status_and_clean_missing_state(runtime):
    url, ready = runtime
    assert get(url, "/health")[0] == 200
    code, data = get(url, "/api/v1/search/status")
    assert code == 200 and data["ready"] is ready
    if ready:
        assert data["model_compatible"]
        assert data["active_generation"]
        assert data["vector_dimension"] == 384
        assert data["verification_basis"] == "persisted_index_verification"
        assert data["declared_revision_verified"] is False
    else:
        assert get(url, "/api/v1/search/semantic", q="clean hotel")[0] == 503


@pytest.mark.parametrize("mode", ["reviews", "aspects", "both"])
@pytest.mark.parametrize("query", ["Khách sạn sạch sẽ gần biển", "Friendly staff"])
def test_real_query_embedding_and_active_isolation(runtime, mode, query):
    url, ready = runtime
    if not ready:
        pytest.skip("clean empty state is intentionally unavailable")
    _, status = get(url, "/api/v1/search/status")
    code, data = get(url, "/api/v1/search/semantic", q=query, mode=mode, top_k=5)
    assert code == 200
    assert data["active_generation"] == status["active_generation"]
    assert data["model_fingerprint"] == status["model_fingerprint"]
    for role in ["reviews", "aspects"]:
        hits = data[role]
        if mode not in {role, "both"}:
            assert hits == []
            continue
        assert 0 < len(hits) <= 5
        assert len({hit["point_id"] for hit in hits}) == len(hits)
        assert [hit["score"] for hit in hits] == sorted(
            [hit["score"] for hit in hits], reverse=True
        )
        for hit in hits:
            assert hit["review_id"] and hit["place_id"]
            assert hit["place_name"] and hit["review_text"]
            assert hit["source_url"].startswith("https://www.tripadvisor.com.vn/")
            assert hit["text_basis"] == "review"
            assert hit["chunk_text_hash"] == (
                "sha256:" + hashlib.sha256(hit["chunk_text"].encode()).hexdigest()
            )
            assert 0 <= hit["chunk_index"] < hit["chunk_count"]
            prediction = (
                hit["aspect_sentiment_id"]
                if role == "aspects"
                else hit["review_sentiment_id"]
            )
            assert hit["point_id"] == point_id(
                data["active_generation"],
                "aspect" if role == "aspects" else "review",
                prediction,
                hit["chunk_index"],
            )
            if role == "aspects":
                assert hit["aspect_sentiment_id"] and hit["aspect_code"]


@pytest.mark.parametrize(
    "params", [{}, {"q": " "}, {"q": "x", "mode": "bad"}, {"q": "x", "top_k": 0}]
)
def test_live_validation(runtime, params):
    assert get(runtime[0], "/api/v1/search/semantic", **params)[0] == 422
