"""Smoke checks for local photo identity, source priority and safe serving."""

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient
from PIL import Image

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.main import create_app
from travel_intelligence.api.routes.explore import TABLES

PINS = [{"input_name": key, "snapshot_id": i} for i, key in enumerate(TABLES, 1)]
PLACE = {
    "place_id": "canonical",
    "name": "Same name",
    "category": "attraction",
    "subcategory": None,
    "province_id": None,
    "province_name": None,
    "latitude": None,
    "longitude": None,
    "address": None,
    "has_comments": False,
    "rn": 1,
    "total": 1,
}


def jpeg(path, color):
    path.parent.mkdir(parents=True, exist_ok=True)
    Image.new("RGB", (16, 12), color).save(path, "JPEG")


@pytest.fixture
def media(tmp_path):
    ta, booking, osm = [tmp_path / s for s in ("tripadvisor", "booking", "osm")]
    jpeg(ta / "images/one/01.jpg", "red")
    ta_record = {
        "source_url": "https://www.tripadvisor.com.vn/Attraction_Review-one.html",
        "images": [
            {
                "downloaded": True,
                "local_path": "data/raw/tripadvisor/images/one/01.jpg",
            },
        ],
    }
    (ta / "tripadvisor_comments.json").write_text(json.dumps([ta_record]))
    jpeg(booking / "by_province/one/images/hotel/01.jpg", "green")
    book_record = {
        "canonical_url": "https://www.booking.com/hotel/vn/one.html",
        "scraped_at": "2026-12-15T00:00:00+00:00",
        "images": [
            {
                "local_path": "data/raw/booking/by_province/one/images/hotel/01.jpg",
                "original_url": "https://cf.bstatic.com/one.jpg",
            },
        ],
        "reviews": [{"key_review": "Guest", "detail_review": "A real review"}],
    }
    (booking / "by_province/one/booking_comments.json").write_text(
        json.dumps([book_record])
    )
    jpeg(osm / "images/node_10/image_001.jpg", "blue")
    osm_record = {
        "place_id": "node_10",
        "source": "google_maps",
        "source_url": "https://www.google.com/maps/place/one",
        "image_key": "one",
        "author": "Photo author",
        "local_path": "images/node_10/image_001.jpg",
    }
    (osm / "metadata.jsonl").write_text(json.dumps(osm_record) + "\n")
    settings = replace(
        ApiSettings.from_env(),
        semantic_enabled=False,
        weather_database_url=None,
        tripadvisor_media_root=str(ta),
        booking_media_root=str(booking),
        osm_media_root=str(osm),
    )
    sources = [
        {
            "place_id": "canonical",
            "source": "osm",
            "source_key": "node:10",
            "source_url": None,
        },
        {
            "place_id": "canonical",
            "source": "booking",
            "source_key": "booking-source",
            "source_url": book_record["canonical_url"],
        },
        {
            "place_id": "canonical",
            "source": "tripadvisor",
            "source_key": "ta-source",
            "source_url": ta_record["source_url"],
        },
    ]
    return settings, sources, (ta, booking, osm)


@pytest.mark.parametrize(
    "source,label",
    [("tripadvisor", "tripadvisor"), ("booking", "booking"), ("osm", "google_maps")],
)
def test_exact_source_mapping_returns_a_real_local_photo(media, source, label):
    settings, sources, _ = media
    db = Mock()
    db.fetch_all.side_effect = [
        PINS,
        sources,
        [PLACE],
        [r for r in sources if r["source"] == source],
    ]
    with TestClient(create_app(settings=settings, database=db)) as client:
        response = client.get("/api/explore/places")
        assert response.status_code == 200
        photo = response.json()["items"][0]["photos"][0]
        assert photo["source"] == label
        assert photo["author"] == ("Photo author" if source == "osm" else None)
        image = client.get(photo["url"])
        assert (
            image.status_code == 200 and image.headers["content-type"] == "image/jpeg"
        )
        assert image.content.startswith(b"\xff\xd8\xff")
        assert image.headers["x-content-type-options"] == "nosniff"
        assert len(db.fetch_all.call_args_list) == 4
        sql, params = db.fetch_all.call_args.args
        assert "m.source_key=t.place_id" in sql and params == [2, 5, 6, "canonical"]


def test_photos_are_prioritized_without_matching_by_name(media):
    settings, sources, _ = media
    db = Mock()
    second = {**PLACE, "place_id": "unrelated", "rn": 2, "total": 2}
    db.fetch_all.side_effect = [PINS, sources, [{**PLACE, "total": 2}, second], sources]
    with TestClient(create_app(settings=settings, database=db)) as client:
        items = client.get("/api/explore/places").json()["items"]
        assert [p["source"] for p in items[0]["photos"]] == [
            "tripadvisor",
            "booking",
            "google_maps",
        ]
        assert items[1]["photos"] == []


def test_unsafe_metadata_missing_files_and_removed_images_are_not_served(
    media, tmp_path
):
    settings, sources, (_, booking, osm) = media
    outside = tmp_path / "outside.jpg"
    jpeg(outside, "white")
    (osm / "images/node_10/escape.jpg").symlink_to(outside)
    with (osm / "metadata.jsonl").open("a") as stream:
        for path in [
            str(outside),
            "../outside.jpg",
            "images/node_10/escape.jpg",
            "images/missing.jpg",
        ]:
            stream.write(json.dumps({"place_id": "node_20", "local_path": path}) + "\n")
    db = Mock()
    db.fetch_all.side_effect = [PINS, sources, [PLACE], [sources[0]]]
    with TestClient(create_app(settings=settings, database=db)) as client:
        registry = client.app.state.place_media
        assert registry._photos[("osm", "node:20")] == []
        photo = client.get("/api/explore/places").json()["items"][0]["photos"][0]
        (osm / "images/node_10/image_001.jpg").unlink()
        assert client.get(photo["url"]).status_code == 404
        assert client.get("/api/explore/media/unknown").status_code == 404


def test_detail_uses_the_same_photos_for_an_old_canonical_id(media):
    settings, sources, _ = media
    db = Mock()
    db.fetch_all.side_effect = [
        PINS,
        [{k: v for k, v in PLACE.items() if k not in {"rn", "total"}}],
        sources,
        sources,
    ]
    with TestClient(create_app(settings=settings, database=db)) as client:
        detail = client.get("/api/explore/places/old-id").json()
        assert detail["redirected_from"] == "old-id"
        assert len(detail["photos"]) == 3
        assert all(set(r) == {"source", "source_key"} for r in detail["source_records"])


def test_ranking_tracks_photos_and_comments_without_requiring_booking_images(media):
    settings, sources, (_, booking, _) = media
    file = booking / "by_province/one/booking_comments.json"
    records = json.loads(file.read_text())
    records.append(
        {
            "canonical_url": "https://www.booking.com/hotel/vn/no-photo.html",
            "reviews": [{"detail_review": "Review without any photo"}],
        }
    )
    file.write_text(json.dumps(records))
    rows = [
        *sources,
        {
            "place_id": "comment-only",
            "source": "booking",
            "source_key": "no-photo",
            "source_url": records[-1]["canonical_url"],
        },
        {
            "place_id": "foody",
            "source": "foody",
            "source_key": "food",
            "has_comments": True,
        },
    ]
    app = create_app(settings=settings, database=Mock())
    with TestClient(app):
        registry = app.state.place_media
        loader = Mock(return_value=rows)
        photos, comments = registry.ranking("version-1", loader)
        assert photos == ("canonical",)
        assert comments == ("canonical", "comment-only", "foody")
        assert registry.ranking("version-1", loader) == (photos, comments)
        assert loader.call_count == 1
        assert registry.ranking("version-2", lambda: []) == ((), ())
        assert registry.tripadvisor.photo_source_urls() == {sources[-1]["source_url"]}


def test_ranking_retries_after_failure_and_shares_cache_between_requests(media):
    settings, sources, _ = media
    with TestClient(create_app(settings=settings, database=Mock())) as client:
        registry = client.app.state.place_media
        loader = Mock(side_effect=[RuntimeError("temporary"), sources])
        with pytest.raises(RuntimeError):
            registry.ranking("version", loader)
        assert registry.ranking("version", loader)[0] == ("canonical",)
        assert loader.call_count == 2
        parallel_loader = Mock(return_value=sources)
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(
                executor.map(
                    lambda _: registry.ranking("new-version", parallel_loader), range(2)
                )
            )
        assert results[0] == results[1]
        assert parallel_loader.call_count == 1
