"""Query-only fixtures; no live model, database or Qdrant writes."""

import hashlib
import json
import stat
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from travel_intelligence.api.main import create_app
from travel_intelligence.qdrant.generation import (
    GenerationStore,
    generation_id,
    identity_contract,
)
from travel_intelligence.qdrant.indexing import TextChunk, point_id, sha256_text
from travel_intelligence.qdrant.search import (
    SemanticQueryError,
    SemanticSearchService,
    SemanticUnavailable,
)


@pytest.fixture
def service(tmp_path):
    identity = identity_contract(
        {"review": 1, "review_sentiment": 2, "review_aspect_sentiment": 3},
        "fixture-build",
        {
            "model": {"id": "fixture-model", "revision": "fixture-revision"},
            "vector": {
                "dimension": 2,
                "normalize": True,
                "distance": "Cosine",
                "datatype": "float32",
            },
            "inference": {"max_seq_length": 128},
        },
        "fixture-config",
        {"reviews": "r", "review_aspects": "a"},
        model_fingerprint="sha256:fixture-model",
    )
    generation = generation_id(identity)
    summary = {
        "expected": 1,
        "actual": 1,
        "missing": 0,
        "unexpected": 0,
        "conflicting": 0,
        "ids_fingerprint": "fixture-ids",
        "payload_fingerprint": "fixture-payloads",
        "vector_dimension": 2,
    }
    store = GenerationStore(tmp_path / "generations.json")
    store.save(
        {
            "version": 1,
            "active": generation,
            "generations": {
                generation: {
                    "status": "ACTIVE",
                    "identity": identity,
                    "verification": {k: dict(summary) for k in identity["collections"]},
                },
            },
        }
    )
    model = SimpleNamespace(
        model_fingerprint=identity["embedding_model_fingerprint"],
        chunks=Mock(
            side_effect=lambda text: (TextChunk(0, 1, text, sha256_text(text)),)
        ),
        encode=Mock(return_value=([1.0, 0.0],)),
    )
    text = "Explicit unit-test review fixture"
    common = {
        "index_generation": generation,
        "text_basis": "review",
        "embedding_model_fingerprint": model.model_fingerprint,
        "embedding_config_fingerprint": "fixture-config",
        "review_id": "fixture-review",
        "place_id": "fixture-place",
        "review_sentiment_id": "fixture-review-prediction",
        "source_record_sk": "fixture-record",
        "source_id": "tripadvisor",
        "sentiment": "positive",
        "confidence": 0.9,
        "chunk_index": 0,
        "chunk_count": 1,
        "chunk_text": text,
        "chunk_text_hash": sha256_text(text),
    }
    points = {}
    for name, kind, prediction in [
        ("r", "review", "fixture-review-prediction"),
        ("a", "aspect", "fixture-aspect-prediction"),
    ]:
        payload = dict(common)
        if kind == "aspect":
            payload.update(aspect="service", aspect_sentiment_id=prediction)
        points[name] = [
            {
                "id": point_id(generation, kind, prediction, 0),
                "score": -0.2,
                "payload": payload,
            }
        ]
    api = SimpleNamespace(
        health=Mock(),
        collection=Mock(
            return_value={
                "config": {
                    "params": {
                        "vectors": {
                            "size": 2,
                            "distance": "Cosine",
                            "datatype": "float32",
                        }
                    }
                }
            }
        ),
        search_points=Mock(side_effect=lambda name, *args, **kwargs: points[name]),
        points=points,
    )
    return SemanticSearchService(
        store, model, api, identity["collections"], "fixture-config"
    )


@pytest.mark.parametrize(
    "mode,counts", [("reviews", (1, 0)), ("aspects", (0, 1)), ("both", (1, 1))]
)
def test_modes_embed_once_and_use_single_pinned_context(service, mode, counts):
    service.store.load = Mock(wraps=service.store.load)
    result = service.search("Khách sạn sạch", mode, 5)
    assert (len(result["reviews"]), len(result["aspects"])) == counts
    service.store.load.assert_called_once()
    service.embedder.encode.assert_called_once()
    for call in service.client.search_points.call_args_list:
        assert call.kwargs["limit"] == 5
        assert (
            call.kwargs["query_filter"]["must"][0]["match"]["value"]
            == result["active_generation"]
        )
    assert next(iter(result[mode if mode != "both" else "reviews"]))["score"] == -0.2


def test_source_record_filter_preserves_generation_and_original_context(service):
    metadata = service.query_metadata()
    service.search(
        "quiet",
        "both",
        100,
        source_record_sks=["fixture-record"],
        expected_generation=metadata["active_generation"],
    )
    for call in service.client.search_points.call_args_list:
        conditions = call.kwargs["query_filter"]["must"]
        assert conditions[-1] == {
            "key": "source_record_sk",
            "match": {"any": ["fixture-record"]},
        }
        assert conditions[0]["match"]["value"] == metadata["active_generation"]
    assert not any(
        c.get("key") == "source_record_sk" for c in service._context()[2]["must"]
    )


def test_rejects_out_of_scope_hits_and_generation_switch(service):
    with pytest.raises(SemanticUnavailable):
        service.search("quiet", source_record_sks=["another-record"])
    service.embedder.encode.reset_mock()
    with pytest.raises(SemanticUnavailable):
        service.search("quiet", expected_generation="another-generation")
    service.embedder.encode.assert_not_called()
    original = service._context()
    service._context = Mock(
        side_effect=[original, ("new-generation", original[1], original[2])]
    )
    with pytest.raises(SemanticUnavailable):
        service.search("quiet", expected_generation=original[0])


@pytest.mark.parametrize("scope", [[], [""], [None], "record"])
def test_rejects_invalid_source_scope(service, scope):
    with pytest.raises(SemanticQueryError):
        service.search("quiet", source_record_sks=scope)


@pytest.mark.parametrize(
    "query,mode,k",
    [("", "reviews", 5), ("  ", "both", 10), ("x", "unknown", 10), ("x", "both", 0)],
)
def test_invalid_inputs(service, query, mode, k):
    with pytest.raises(SemanticQueryError):
        service.search(query, mode, k)
    service.embedder.encode.assert_not_called()


def test_long_query(service):
    service.embedder.chunks.return_value = ()
    service.embedder.chunks.side_effect = None
    with pytest.raises(SemanticQueryError):
        service.search("too many chunks")


def test_no_active_and_model_mismatch(service):
    service.embedder.model_fingerprint = "sha256:other"
    with pytest.raises(SemanticUnavailable):
        service.search("query")
    assert not service.status()["ready"]
    service.store.path.unlink()
    with pytest.raises(SemanticUnavailable):
        service.search("query")


def test_collection_failure_is_not_partial_success(service):
    def failed(name, *args, **kwargs):
        if name == "a":
            raise OSError("private server response")
        return service.client.points[name]

    service.client.search_points.side_effect = failed
    with pytest.raises(SemanticUnavailable, match="unavailable"):
        service.search("query", "both")
    service.client.health.side_effect = OSError("unreachable")
    assert service.status()["ready"] is False


@pytest.mark.parametrize(
    "key,value",
    [
        ("index_generation", "legacy"),
        ("embedding_model_fingerprint", "wrong"),
        ("chunk_text_hash", "wrong"),
        ("confidence", float("nan")),
    ],
)
def test_reject_conflicting_or_legacy_results(service, key, value):
    service.client.points["r"][0]["payload"][key] = value
    with pytest.raises(SemanticUnavailable):
        service.search("query")


def test_query_never_saves_locks_or_changes_state(service):
    before = service.store.path.read_bytes()
    service.store.save = Mock(side_effect=AssertionError("state write"))
    service.store.locked = Mock(
        side_effect=AssertionError("query acquired writer lock")
    )
    assert service.status()["ready"]
    service.search("query", "both")
    assert service.store.path.read_bytes() == before


def test_atomic_state_permissions_survive_replacements(service):
    old_inode = service.store.path.stat().st_ino
    state = service.store.load()
    for _ in range(2):
        service.store.save(state)
        assert stat.S_IMODE(service.store.path.stat().st_mode) == 0o640
    assert service.store.path.stat().st_ino != old_inode
    assert service.store.load() == state


def test_http_contracts_and_validation(service):
    from dataclasses import replace

    from travel_intelligence.api.config import ApiSettings

    database = SimpleNamespace(
        fetch_all=Mock(
            return_value=[
                {
                    "review_sk": "fixture-review",
                    "place_id": "fixture-place",
                    "source_record_sk": "fixture-record",
                    "review_text": "Full fixture review",
                    "place_name": "Fixture entity",
                    "source_uri": "https://www.tripadvisor.com.vn/Hotel_Review-fixture",
                }
            ]
        )
    )
    settings = replace(ApiSettings.from_env(), tripadvisor_source_record_snapshot=4)
    with TestClient(
        create_app(settings=settings, database=database, semantic_service=service)
    ) as client:
        assert client.get("/api/v1/search/status").json()["ready"] is True
        for mode in ("reviews", "aspects", "both"):
            response = client.get(
                "/api/v1/search/semantic",
                params={
                    "q": "clean hotel",
                    "mode": mode,
                    "top_k": 5,
                },
            )
            assert response.status_code == 200
            assert response.json()["mode"] == mode
            for hit in response.json()["reviews"] + response.json()["aspects"]:
                assert hit["place_name"] == "Fixture entity"
                assert hit["review_text"] == "Full fixture review"
                assert hit["source_url"].startswith("https://www.tripadvisor.com.vn/")
        for params in (
            {},
            {"q": " "},
            {"q": "x", "mode": "bad"},
            {"q": "x", "top_k": 101},
        ):
            assert (
                client.get("/api/v1/search/semantic", params=params).status_code == 422
            )
        service.store.path.unlink()
        response = client.get("/api/v1/search/semantic", params={"q": "query"})
        assert response.status_code == 503
        assert "private" not in response.text


def test_missing_runtime_does_not_break_health():
    with TestClient(create_app()) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/api/v1/search/status").json()["ready"] is False
        assert (
            client.get("/api/v1/search/semantic", params={"q": "x"}).status_code == 503
        )


def test_failed_initialization_preserves_gold_and_liveness(monkeypatch):
    from dataclasses import replace

    from travel_intelligence.api.config import ApiSettings

    monkeypatch.setattr(
        SemanticSearchService,
        "from_environment",
        Mock(side_effect=FileNotFoundError("private model path")),
    )
    settings = replace(ApiSettings.from_env(), semantic_enabled=True)
    with TestClient(create_app(settings=settings)) as client:
        assert client.get("/health").status_code == 200
        response = client.get("/api/v1/search/status")
        assert response.status_code == 200 and not response.json()["ready"]
        assert "private" not in response.text


def test_repeated_queries_leave_identical_payloads(service):
    before = hashlib.sha256(
        json.dumps(service.client.points, sort_keys=True).encode()
    ).hexdigest()
    first = service.search("same query", "both")
    second = service.search("same query", "both")
    assert (
        first["reviews"] == second["reviews"] and first["aspects"] == second["aspects"]
    )
    assert (
        before
        == hashlib.sha256(
            json.dumps(service.client.points, sort_keys=True).encode()
        ).hexdigest()
    )
