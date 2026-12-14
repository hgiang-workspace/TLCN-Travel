import hashlib
import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import rfc8785
from fastapi.testclient import TestClient

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.semantic_entities import enrich_entities, tripadvisor_url
from travel_intelligence.api.semantic_media import TripAdvisorMedia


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


def media_fixture(root):
    image = root / "images" / "fixture" / "01.jpg"
    image.parent.mkdir(parents=True)
    for index in range(1, 4):
        image.with_name(f"{index:02}.jpg").write_bytes(f"fixture photo {index}".encode())
    record = {
        "source_url": "https://www.tripadvisor.com.vn/Attraction_Review-fixture.html",
        "entity_name": "Fixture place",
        "images": [{"downloaded": True, "local_path": f"data/raw/tripadvisor/images/fixture/{index:02}.jpg"} for index in range(1, 4)],
    }
    (root / "tripadvisor_comments.json").write_text(json.dumps([record]), encoding="utf-8")
    return record, hashlib.sha256(rfc8785.dumps(record)).hexdigest(), image


def test_photo_requires_matching_source_url_and_payload(tmp_path):
    record, payload, image = media_fixture(tmp_path)
    media = TripAdvisorMedia(str(tmp_path))
    media.load()
    photo_id = media.image_id(record["source_url"], payload)
    assert len(media.image_ids(record["source_url"], payload)) == 3
    assert photo_id and media.file(photo_id) == image
    assert media.image_id(record["source_url"], "different-version") is None
    assert media.image_id("https://www.tripadvisor.com.vn/other-place", payload) is None
    assert media.file("../../tripadvisor_comments.json") is None
    assert media._image_path("data/raw/tripadvisor/images/../tripadvisor_comments.json") is None
    image.unlink()
    assert media.file(photo_id) is None


def test_missing_photo_dataset_is_optional(tmp_path):
    media = TripAdvisorMedia(str(tmp_path))
    media.load()
    assert media.image_id("https://www.tripadvisor.com.vn/fixture", "payload") is None


def test_photo_endpoint_serves_registered_images_only(tmp_path):
    from travel_intelligence.api.config import ApiSettings
    from travel_intelligence.api.main import create_app

    record, payload, image = media_fixture(tmp_path)
    settings = replace(ApiSettings.from_env(), semantic_enabled=False,
                       weather_database_url=None, tripadvisor_media_root=str(tmp_path))
    with TestClient(create_app(settings=settings)) as client:
        photo_id = client.app.state.tripadvisor_media.image_id(record["source_url"], payload)
        response = client.get(f"/api/v1/media/tripadvisor/{photo_id}")
        assert response.status_code == 200
        assert response.headers["content-type"] == "image/jpeg"
        assert response.content == image.read_bytes()
        assert client.get("/api/v1/media/tripadvisor/unregistered").status_code == 404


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
        "payload_hash": "fixture-payload",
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
        assert hit["image_url"] is None


def test_image_lookup_uses_the_pinned_source_payload():
    _, result, settings, row = inputs()
    image_urls_for = Mock(return_value=[f"http://api.test/api/v1/media/tripadvisor/photo-{index}" for index in range(1, 4)])
    enriched = enrich_entities(SimpleNamespace(fetch_all=Mock(return_value=[row])), settings,
                               result, image_urls_for=image_urls_for)
    assert all(call.args == (row["source_uri"], row["payload_hash"]) for call in image_urls_for.call_args_list)
    for hit in enriched["reviews"] + enriched["aspects"]:
        assert hit["image_urls"] == image_urls_for.return_value
        assert hit["image_url"] == image_urls_for.return_value[0]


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
