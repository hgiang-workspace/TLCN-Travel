"""Read-only semantic mapping and canonical Explore response smoke checks."""

from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.explore_search import retrieve_matches
from travel_intelligence.api.main import create_app
from travel_intelligence.api.routes.explore import TABLES
from travel_intelligence.qdrant.search import SemanticUnavailable

META = {
    "active_generation": "generation",
    "silver_build_id": "build",
    "silver_snapshots": {
        "review": 11,
        "review_sentiment": 12,
        "review_aspect_sentiment": 13,
    },
    "model_id": "model",
    "model_fingerprint": "fingerprint",
    "config_fingerprint": "config",
}
PINS = {key: i for i, key in enumerate(TABLES, 1)}
SETTINGS = SimpleNamespace(
    tripadvisor_source_record_snapshot=21, tripadvisor_dim_place_snapshot=31
)


def bridge(key="a", canonical="canonical-a"):
    return {
        "source_record_sk": "record-" + key,
        "legacy_place_id": "legacy-" + key,
        "source_uri": "https://www.tripadvisor.com.vn/Attraction_Review-"
        + key
        + ".html",
        "mapped_place_id": canonical,
        "canonical_place_id": canonical,
    }


def hit(key="a", score=0.8):
    row = bridge(key)
    return {
        "source_record_sk": row["source_record_sk"],
        "place_id": row["legacy_place_id"],
        "source_url": row["source_uri"],
        "source_id": "tripadvisor",
        "score": score,
    }


@pytest.fixture
def setup(monkeypatch):
    enrich = Mock(side_effect=lambda database, settings, result: result)
    monkeypatch.setattr(
        "travel_intelligence.api.explore_search.enrich_entities", enrich
    )
    service = SimpleNamespace(
        query_metadata=Mock(return_value=deepcopy(META)),
        search=Mock(
            return_value={
                **deepcopy(META),
                "reviews": [hit("a", 0.8), hit("b", 0.7)],
                "aspects": [hit("a", 0.9)],
            }
        ),
    )
    database = Mock()
    database.fetch_all.return_value = [bridge(), bridge("b")]
    return service, database, enrich


def test_prefilters_exact_source_records_and_groups_review_aspect_hits(setup):
    service, database, enrich = setup
    result = retrieve_matches(
        service,
        database,
        SETTINGS,
        PINS,
        "SELECT place_id FROM scoped WHERE province_id=?",
        ["province"],
        "quiet 100% '",
    )
    assert result.scores == {"canonical-a": 0.9}
    service.search.assert_called_once_with(
        "quiet 100% '",
        "both",
        100,
        source_record_sks=["record-a", "record-b"],
        expected_generation="generation",
    )
    sql, params = database.fetch_all.call_args.args
    assert "quiet 100% '" not in sql and params == [
        "province",
        11,
        21,
        "build",
        "build",
        5,
        2,
    ]
    assert "t.source_url=s.source_uri" in sql and "m.source_key=t.place_id" in sql
    enrich.assert_called_once()


def test_skips_missing_ambiguous_and_outside_filter_records(setup):
    service, database, _ = setup
    service.search.return_value["reviews"] = [hit()]
    database.fetch_all.return_value = [
        bridge(),
        bridge("missing", None),
        bridge("x", "one"),
        bridge("x", "two"),
        {**bridge("outside"), "canonical_place_id": None},
    ]
    result = retrieve_matches(service, database, SETTINGS, PINS, "scope", [], "quiet")
    assert result.unmapped == 1 and result.ambiguous == 1
    assert service.search.call_args.kwargs["source_record_sks"] == ["record-a"]
    assert result.scores == {"canonical-a": 0.9}


def test_empty_scope_does_not_run_embedding_or_qdrant(setup):
    service, database, enrich = setup
    database.fetch_all.return_value = [{**bridge(), "canonical_place_id": None}]
    result = retrieve_matches(service, database, SETTINGS, PINS, "scope", [], "quiet")
    assert result.scores == {}
    service.search.assert_not_called()
    enrich.assert_not_called()


def test_missing_corpus_is_not_reported_as_an_empty_search(setup):
    service, database, _ = setup
    database.fetch_all.return_value = []
    with pytest.raises(GoldReadinessError):
        retrieve_matches(service, database, SETTINGS, PINS, "scope", [], "quiet")
    service.search.assert_not_called()


@pytest.mark.parametrize("failure", ["generation", "record", "url", "score"])
def test_rejects_changed_generation_or_conflicting_result_identity(setup, failure):
    service, database, _ = setup
    if failure == "generation":
        service.search.return_value["active_generation"] = "changed"
    elif failure == "record":
        service.search.return_value["reviews"][0]["source_record_sk"] = "unknown"
    elif failure == "url":
        service.search.return_value["reviews"][0]["source_url"] = (
            "https://www.tripadvisor.com.vn/other"
        )
    else:
        service.search.return_value["reviews"][0]["score"] = float("nan")
    with pytest.raises(SemanticUnavailable):
        retrieve_matches(service, database, SETTINGS, PINS, "scope", [], "quiet")


def test_http_returns_canonical_cards_once_with_corpus_and_snapshot_metadata(setup):
    service, database, _ = setup
    row = {
        "place_id": "canonical-a",
        "name": "Real place",
        "category": None,
        "subcategory": None,
        "province_id": None,
        "province_name": None,
        "latitude": None,
        "longitude": None,
        "address": None,
    }
    database.fetch_all.side_effect = [
        [{"input_name": key, "snapshot_id": value} for key, value in PINS.items()],
        [bridge(), bridge("b")],
        [row],
        [],
        [
            {
                "place_id": "canonical-a",
                "source": "tripadvisor",
                "source_key": "new-source-key",
                "source_url": bridge()["source_uri"],
            }
        ],
    ]
    settings = replace(
        ApiSettings.from_env(),
        tripadvisor_source_record_snapshot=21,
        tripadvisor_dim_place_snapshot=31,
    )
    client = TestClient(
        create_app(settings=settings, database=database, semantic_service=service)
    )
    response = client.get("/api/explore/search", params={"q": "quiet"})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["total"] == 1 and body["items"][0]["place_id"] == "canonical-a"
    assert (
        body["items"][0]["semantic_score"] == 0.9 and body["items"][0]["photos"] == []
    )
    assert body["active_generation"] == "generation" and body["retrieval_limit"] == 100
    assert body["data_version"]["travel.silver_v2.source_record"] == "21"
    assert all(isinstance(v, str) for v in body["data_version"].values())
    assert "geometry" not in body["items"][0]


def test_http_validation_and_unavailable_do_not_fall_back_to_name_search():
    database = Mock()
    client = TestClient(create_app(database=database))
    for query in ({"q": " "}, {"q": "a" * 501}, {"q": "quiet", "category": "other"}):
        assert client.get("/api/explore/search", params=query).status_code == 422
    assert client.get("/api/explore/search", params={"q": "quiet"}).status_code == 503
    database.fetch_all.assert_not_called()
