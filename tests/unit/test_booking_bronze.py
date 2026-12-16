import copy
import json
from datetime import date, datetime, timezone
from io import BytesIO

import pyarrow.parquet as pq
import pytest

from travel_intelligence.ingestion.booking import adapt_booking, load_booking_geography
from travel_intelligence.ingestion.bronze_writer import (
    BRONZE_SCHEMA,
    LocalObjectStore,
    publish_bronze,
)
from travel_intelligence.ingestion.import_snapshot import (
    prepare_import,
    prepare_import_batches,
)


def record(identity="r1", scope="phu-quoc", name="Phú Quốc"):
    return {
        "record_id": identity,
        "source": "booking",
        "province_id": "vn-travel-geo:" + scope,
        "province": name,
        "stay": {
            "checkin": "2026-12-19",
            "checkout": "2026-12-20",
            "group_adults": 2,
            "no_rooms": 1,
            "group_children": 0,
            "children_ages": [],
        },
        "entity_name": "Fixture hotel",
        "source_url": "https://www.booking.com/hotel/vn/fixture.vi.html?checkin=2026-12-19",
        "canonical_url": "https://www.booking.com/hotel/vn/fixture.html",
        "price_raw": "",
        "price_vnd": None,
        "rating": 9.2,
        "address": "",
        "images": [
            {
                "index": 1,
                "original_url": "https://example.test/source.jpg",
                "local_path": "images/source.jpg",
            }
        ],
        "reviews": [
            {"index": 1, "key_review": "Tiêu đề", "detail_review": "Nội dung nguồn."}
        ],
        "status": "partial",
        "missing_fields": ["price_raw", "address"],
        "error": "",
        "crawler_version": "1.0.0",
        "scraped_at": "2026-12-07T16:04:11+07:00",
        "images_downloaded": 1,
        "review_count": 1,
    }


def write(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
    return path


def test_payload_keeps_raw_fields_and_maps_search_scope(tmp_path):
    original = record()
    path = write(tmp_path / "booking.json", [original])
    before = path.read_bytes()
    result = prepare_import("booking", path)
    assert result.accepted_records == 1 and result.nested_review_count == 1
    row = result.rows[0]
    payload = json.loads(row.payload_json)
    assert row.source_record_id == original["record_id"]
    assert row.source_uri == original["canonical_url"]
    assert row.source_collected_at_raw == original["scraped_at"]
    assert payload["province_id_raw"] == original["province_id"]
    assert payload["province_id"] == "kien-giang" and payload["destination_id"] == 43
    assert payload["province_role"] == "search_target_not_verified_property_location"
    assert all(payload[k] == v for k, v in original.items() if k != "province_id")
    assert payload["price_vnd"] is None and payload["status"] == "partial"
    assert path.read_bytes() == before


@pytest.mark.parametrize(
    "mutation",
    ["duplicate", "url", "stay", "count", "scope", "naive_time", "missing_reviews"],
)
def test_invalid_records_fail_before_publication(tmp_path, mutation):
    row = record()
    rows = [row]
    if mutation == "duplicate":
        rows.append(copy.deepcopy(row))
    if mutation == "url":
        row["canonical_url"] = "https://example.test/fixture.html"
    if mutation == "stay":
        row["stay"]["checkout"] = row["stay"]["checkin"]
    if mutation == "count":
        row["review_count"] = 500
    if mutation == "scope":
        row["province"] = "Hà Nội"
    if mutation == "naive_time":
        row["scraped_at"] = "2026-12-07T16:04:11"
    if mutation == "missing_reviews":
        row.pop("reviews")
        row.pop("review_count")
    with pytest.raises(ValueError, match="Snapshot rejected"):
        prepare_import("booking", write(tmp_path / "invalid.json", rows))


def test_unknown_scope_retains_null_ids(tmp_path):
    path = write(tmp_path / "unknown.json", [record(scope="unknown", name="Unknown")])
    batch = prepare_import("booking", path)
    payload = json.loads(batch.rows[0].payload_json)
    assert payload["province_id"] is None and payload["destination_id"] is None
    assert any(w.code == "unmapped_search_scope" for w in batch.warnings)


def test_directory_ignores_legacy_and_keeps_cross_target_observations(tmp_path):
    write(tmp_path / "booking_comments.json", [record()])
    write(tmp_path / "phu-quoc/booking_comments.json", [record()])
    write(
        tmp_path / "kien-giang/booking_comments.json",
        [record("r2", "kien-giang", "Kiên Giang")],
    )
    batches = prepare_import_batches("booking", tmp_path)
    assert len(batches) == 2 and sum(b.accepted_records for b in batches) == 2
    assert (
        sum(w.code == "cross_target_property" for b in batches for w in b.warnings) == 1
    )
    assert {json.loads(b.rows[0].payload_json)["destination_id"] for b in batches} == {
        32,
        43,
    }


def test_directory_rejects_duplicate_ids_and_escaping_symlinks(tmp_path):
    root = tmp_path / "inputs"
    write(root / "a/booking_comments.json", [record()])
    write(root / "b/booking_comments.json", [record()])
    with pytest.raises(ValueError, match="Duplicate Booking record_id"):
        prepare_import_batches("booking", root)
    (root / "b/booking_comments.json").unlink()
    outside = write(tmp_path / "outside.json", [record("r2")])
    (root / "b/booking_comments.json").symlink_to(outside)
    with pytest.raises(ValueError, match="inside the selected directory"):
        prepare_import_batches("booking", root)


def test_publication_resume_preserves_parquet_and_manifest(tmp_path):
    path = write(tmp_path / "raw.json", [record()])
    batch = adapt_booking(path, ingested_at=datetime(2026, 12, 15, tzinfo=timezone.utc))
    store = LocalObjectStore(tmp_path / "store")
    with pytest.raises(RuntimeError, match="staging"):
        publish_bronze(store, batch, fail_after_staging=True)
    assert not (store.root / "bronze/_manifests").exists()
    first = publish_bronze(store, batch, ingest_date=date(2026, 12, 15))
    saved = (store.root / first.manifest_key).read_bytes()
    second = publish_bronze(store, adapt_booking(path), ingest_date=date(2026, 12, 16))
    assert (
        second.status == "already_published" and second.parquet_key == first.parquet_key
    )
    assert (store.root / first.manifest_key).read_bytes() == saved
    table = pq.read_table(BytesIO((store.root / first.parquet_key).read_bytes()))
    assert table.schema == BRONZE_SCHEMA and table.num_rows == 1
    assert (
        json.loads(table["payload_json"][0].as_py())["reviews"] == record()["reviews"]
    )


def test_catalog_version_participates_in_batch_identity(tmp_path):
    path = write(tmp_path / "raw.json", [record()])
    first = adapt_booking(path)
    names, mappings, meta = load_booking_geography()
    changed = adapt_booking(
        path, geography=(names, mappings, {**meta, "fingerprint": "different"})
    )
    assert first.batch_id != changed.batch_id
