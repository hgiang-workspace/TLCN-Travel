import json
from datetime import datetime, timezone

import pytest

from travel_intelligence.ingestion.adapters import adapt_tourism_events
from travel_intelligence.ingestion.bronze_read import pin_bronze_objects
from travel_intelligence.ingestion.bronze_selection import (
    BronzeSelection,
    open_selection,
    selection_from_metadata,
)
from travel_intelligence.ingestion.bronze_writer import LocalObjectStore, publish_bronze


def test_booking_keeps_the_whole_verified_import_group():
    keys = ["bronze/_manifests/booking/one.json", "bronze/_manifests/booking/two.json"]
    metadata = {
        "summary": {
            "source": "booking",
            "state": "VERIFIED",
            "batch_count": 2,
            "accepted_records": 8,
            "batches": [{"manifest_key": k} for k in keys],
        }
    }
    selected = selection_from_metadata("booking", metadata, "run")
    assert selected.keys == tuple(keys) and selected.expected_rows == 8
    metadata["summary"]["batch_count"] = 3
    with pytest.raises(ValueError, match="Incomplete"):
        selection_from_metadata("booking", metadata)


def test_dry_run_and_other_source_are_not_inputs():
    assert (
        selection_from_metadata(
            "foody", {"summary": {"source": "foody", "state": "DRY_RUN"}}
        )
        is None
    )
    assert (
        selection_from_metadata(
            "tripadvisor", {"summary": {"source": "foody", "state": "VERIFIED"}}
        )
        is None
    )
    assert (
        selection_from_metadata(
            "tiktok", {"summary": {"source": "tiktok", "state": "VERIFIED"}}
        )
        is None
    )


def test_scoped_event_completion_and_duplicate_keys():
    selected = selection_from_metadata(
        "tourism_events",
        {
            "manifest_key": "bronze/_manifests/tourism_events/one.json",
            "status": "published",
            "dagster/row_count": 58,
        },
    )
    assert selected.expected_rows == 58 and len(selected.keys) == 1
    with pytest.raises(ValueError, match="Invalid"):
        selection_from_metadata(
            "booking",
            {
                "summary": {
                    "source": "booking",
                    "state": "VERIFIED",
                    "batch_count": 2,
                    "accepted_records": 2,
                    "batches": [{"manifest_key": "bronze/_manifests/booking/a.json"}]
                    * 2,
                }
            },
        )


def test_open_selection_checks_count_type_cutoff_and_immutable_pins(tmp_path):
    path = tmp_path / "events.json"
    path.write_text(
        json.dumps(
            [
                {
                    "event_id": "one",
                    "event_name": "Event",
                    "event_type": "festival",
                    "province": "Hà Nội",
                    "province_id": "ha-noi",
                    "destination_id": 23,
                    "start_date": "2026-01-01",
                    "end_date": "2026-01-02",
                    "source": "vietnam_tourism",
                    "source_url": "https://example.test/event",
                    "crawl_time": "2026-01-01T00:00:00+00:00",
                }
            ]
        )
    )
    batch = adapt_tourism_events(path)
    store = LocalObjectStore(tmp_path / "store")
    published = publish_bronze(store, batch)
    keys = (published.manifest_key,)
    cutoff = datetime.max.replace(tzinfo=timezone.utc)
    pins = pin_bronze_objects(store, list(keys))
    assert (
        open_selection(store, "tourism_events", BronzeSelection(keys, 1), cutoff)
        == pins
    )
    with pytest.raises(ValueError, match="row count"):
        open_selection(store, "tourism_events", BronzeSelection(keys, 2), cutoff)
    with pytest.raises(ValueError, match="cutoff"):
        open_selection(
            store,
            "tourism_events",
            BronzeSelection(keys, 1),
            datetime.min.replace(tzinfo=timezone.utc),
        )
    with pytest.raises(ValueError, match="another source"):
        open_selection(store, "foody", BronzeSelection(keys, 1), cutoff)
    from dataclasses import asdict

    expected = asdict(pins[0])
    expected["manifest_sha256"] = "sha256:wrong"
    with pytest.raises(ValueError, match="integrity pins"):
        open_selection(
            store, "tourism_events", BronzeSelection(keys, 1, pins=(expected,)), cutoff
        )
