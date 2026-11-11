from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.semantic_entities import enrich_entities, tripadvisor_url


@pytest.mark.parametrize(
    "value",
    [
        "https://example.test/place/1",
        "javascript:alert(1)",
        "https://tripadvisor.com.vn.evil.test/",
        None,
        "https://user:password@tripadvisor.com/",
    ],
)
def test_reject_placeholder_and_unsafe_urls(value):
    assert tripadvisor_url(value) is None


def test_original_url_is_not_reconstructed():
    url = "https://www.tripadvisor.com.vn/Hotel_Review-original.html?x=1"
    assert tripadvisor_url(url) == url


def inputs():
    hit = {"review_id": "review'1", "place_id": "place1", "source_record_sk": "record1"}
    result = {
        "reviews": [dict(hit)],
        "aspects": [dict(hit)],
        "silver_build_id": "build1",
        "silver_snapshots": {"review": 11},
    }
    settings = SimpleNamespace(
        tripadvisor_source_record_snapshot=22, tripadvisor_dim_place_snapshot=33
    )
    row = {
        "review_sk": "review'1",
        "place_id": "place1",
        "source_record_sk": "record1",
        "place_name": "Explicit fixture entity",
        "review_text": "Full fixture review",
        "source_uri": "https://www.tripadvisor.com.vn/Attraction_Review-fixture.html",
    }
    return hit, result, settings, row


def test_batched_exact_mapping_uses_pins_and_one_query_for_both_groups():
    _, result, settings, row = inputs()
    database = SimpleNamespace(fetch_all=Mock(return_value=[row]))
    enriched = enrich_entities(database, settings, result)
    database.fetch_all.assert_called_once()
    sql, params = database.fetch_all.call_args.args
    assert "FOR VERSION AS OF ?" in sql and "review'1" not in sql
    assert params == (11, 22, 33, "build1", "build1", "review'1")
    for hit in enriched["reviews"] + enriched["aspects"]:
        assert hit["place_name"] == row["place_name"]
        assert hit["review_text"] == row["review_text"]
        assert hit["source_url"] == row["source_uri"]


@pytest.mark.parametrize("fault", ["missing", "duplicate", "foreign", "placeholder"])
def test_entity_mapping_fails_closed_on_unverified_identity(fault):
    _, result, settings, row = inputs()
    if fault == "foreign":
        row["place_id"] = "wrong-place"
    if fault == "placeholder":
        row["source_uri"] = "https://example.test/place/1"
    rows = [] if fault == "missing" else [row, row] if fault == "duplicate" else [row]
    with pytest.raises(GoldReadinessError):
        enrich_entities(
            SimpleNamespace(fetch_all=Mock(return_value=rows)), settings, result
        )


def test_requires_explicit_source_snapshot():
    _, result, settings, _ = inputs()
    settings.tripadvisor_source_record_snapshot = None
    db = SimpleNamespace(fetch_all=Mock())
    with pytest.raises(GoldReadinessError):
        enrich_entities(db, settings, result)
    db.fetch_all.assert_not_called()
