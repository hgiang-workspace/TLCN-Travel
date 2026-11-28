"""Synthetic native captures only; no API, MinIO or live lakehouse calls."""

import hashlib
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlencode

import pytest

from travel_intelligence.ingestion import weather_archive as archive
from travel_intelligence.ingestion.open_meteo_capture import (
    FIXED_PARAMETERS,
    validate_response,
)
from travel_intelligence.ingestion.open_meteo_request import DAILY, ENDPOINT


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=True), encoding="utf-8")


def native_fixture(tmp_path, *, points=1, reused=False):
    run = tmp_path / "run_fixture"
    run.mkdir()
    specification = {
        "version": "open-meteo-archive-request-plan-v1", "endpoint": ENDPOINT,
        "points": [],
    }
    for index in range(points):
        params = {
            "latitude": str(10.0 + index / 100), "longitude": "106.0",
            "start_date": "2020-01-01", "end_date": "2020-01-02",
            **FIXED_PARAMETERS,
        }
        specification["points"].append({
            "location_label_raw": f"Fixture label {index}",
            "reference_csv": f"fixture_{index}.csv",
            "reference_csv_sha256": "a" * 64,
            "requested_latitude": 10.0 + index / 100,
            "requested_longitude": 106.0, "request_parameters": params,
            "request_url": ENDPOINT + "?" + urlencode(params),
        })
    plan_id = "sha256:" + hashlib.sha256(json.dumps(
        specification, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")).hexdigest()
    plan = {
        "mode": "PLAN", "network_authorized": False, "writes_authorized": False,
        "plan_id": plan_id, "request_specification": specification,
        "request_count": points, "start_date": "2020-01-01",
        "end_date": "2020-01-02", "expected_days_per_point": 2,
    }
    write_json(run / "request-plan.json", plan)
    summary = {
        "mode": "CAPTURE", "complete": True, "interrupted": False,
        "plan_id": plan_id, "requested_count": points, "captured_count": points,
        "reused_count": points if reused else 0,
        "downloaded_count": 0 if reused else points,
        "plan_report_sha256": archive.sha256((run / "request-plan.json").read_bytes()),
        "items": [],
    }
    for index, point in enumerate(specification["points"], 1):
        folder = run / f"point_{index:04d}"
        folder.mkdir()
        response = {
            "latitude": 10.25, "longitude": 106.25,
            "timezone": "Asia/Ho_Chi_Minh", "utc_offset_seconds": 25200,
            "daily_units": {
                "time": "iso8601",
                **{field: "mm" if field == "rain_sum" else "°C" for field in DAILY},
            },
            "daily": {
                "time": ["2020-01-01", "2020-01-02"],
                "temperature_2m_min": [20, 21],
                "temperature_2m_mean": [25, 26],
                "temperature_2m_max": [30, 31], "rain_sum": [0, 1.25],
            },
        }
        write_json(folder / "response.json", response)
        write_json(folder / "request.json", {
            **point, "plan_id": plan_id,
            "request_started_at_utc": "2026-11-28T11:00:00+00:00",
        })
        receipt = {
            "status": "captured", "response_verified": True,
            "http_status": 200, "final_url": point["request_url"],
            "location_label_raw": point["location_label_raw"],
            "retrieved_at_utc": "2026-11-28T11:00:01+00:00",
            "response_sha256": archive.sha256((folder / "response.json").read_bytes()),
            "validation": validate_response(response, point["request_parameters"]),
        }
        if reused:
            write_json(folder / "origin-receipt.json", receipt)
            receipt = {
                **receipt, "reused": True,
                "origin_receipt_sha256": archive.sha256(
                    (folder / "origin-receipt.json").read_bytes()
                ),
            }
        write_json(folder / "receipt.json", receipt)
        summary["items"].append(receipt)
    write_json(run / "summary.json", summary)
    return run


def update_receipt(run, receipt):
    write_json(run / "point_0001/receipt.json", receipt)
    summary = json.loads((run / "summary.json").read_bytes())
    summary["items"][0] = receipt
    write_json(run / "summary.json", summary)


def test_preserves_native_values_both_coordinates_and_stable_identity(tmp_path):
    run = native_fixture(tmp_path)
    before = {p: p.read_bytes() for p in run.rglob("*.json")}
    first = archive.adapt_archive(run)
    second = archive.adapt_archive(run)
    assert first.batch_id == second.batch_id
    assert [r.payload_hash for r in first.rows] == [r.payload_hash for r in second.rows]
    assert first.accepted_records == 2
    assert first.record_type == "daily_weather_api_v1"
    payload = json.loads(first.rows[1].payload_json)
    assert payload["source_api_day"]["rain_sum"] == 1.25
    assert payload["request_context"]["requested_latitude"] == 10.0
    assert payload["response_context"]["latitude"] == 10.25
    assert payload["response_context"]["daily_units"]["rain_sum"] == "mm"
    assert first.rows[1].source_uri.startswith(ENDPOINT + "?")
    assert first.rows[1].source_collected_at_raw == "2026-11-28T11:00:01+00:00"
    assert payload["geography_mapping_applied"] is False
    assert before == {p: p.read_bytes() for p in run.rglob("*.json")}


def test_same_grid_body_for_different_requested_points_has_distinct_keys(tmp_path):
    run = native_fixture(tmp_path, points=2)
    assert (run / "point_0001/response.json").read_bytes() == (
        run / "point_0002/response.json"
    ).read_bytes()
    batch = archive.adapt_archive(run)
    assert batch.accepted_records == len({r.source_record_id for r in batch.rows}) == 4


@pytest.mark.parametrize("field,value", [
    ("complete", False), ("captured_count", 0), ("reused_count", 1),
])
def test_incomplete_or_inconsistent_run_cannot_be_published(tmp_path, field, value):
    run = native_fixture(tmp_path)
    summary = json.loads((run / "summary.json").read_bytes())
    summary[field] = value
    write_json(run / "summary.json", summary)
    with pytest.raises(ValueError):
        archive.adapt_archive(run)


def test_changed_native_body_is_rejected_even_when_flag_is_verified(tmp_path):
    run = native_fixture(tmp_path)
    with (run / "point_0001/response.json").open("ab") as stream:
        stream.write(b" ")
    with pytest.raises(ValueError, match="body mismatch"):
        archive.adapt_archive(run)


def test_units_are_rechecked_from_body_not_copied_from_receipt(tmp_path):
    run = native_fixture(tmp_path)
    path = run / "point_0001/response.json"
    response = json.loads(path.read_bytes())
    response["daily_units"]["rain_sum"] = "inch"
    write_json(path, response)
    receipt = json.loads((run / "point_0001/receipt.json").read_bytes())
    receipt["response_sha256"] = archive.sha256(path.read_bytes())
    update_receipt(run, receipt)
    with pytest.raises(ValueError, match="daily units"):
        archive.adapt_archive(run)


def test_missing_request_metadata_is_not_invented(tmp_path):
    run = native_fixture(tmp_path)
    (run / "point_0001/request.json").unlink()
    with pytest.raises(ValueError, match="Missing capture evidence"):
        archive.adapt_archive(run)


def test_reused_origin_is_retained_and_hash_checked(tmp_path):
    run = native_fixture(tmp_path, reused=True)
    batch = archive.adapt_archive(run)
    assert any(p["file"].endswith("origin-receipt.json") for p in batch.files)
    with (run / "point_0001/origin-receipt.json").open("ab") as stream:
        stream.write(b" ")
    with pytest.raises(ValueError, match="origin receipt hash"):
        archive.adapt_archive(run)


def test_new_valid_native_values_change_batch_and_payload_hashes(tmp_path):
    run = native_fixture(tmp_path)
    first = archive.adapt_archive(run)
    path = run / "point_0001/response.json"
    response = json.loads(path.read_bytes())
    response["daily"]["rain_sum"][1] = 8.2
    write_json(path, response)
    receipt = json.loads((run / "point_0001/receipt.json").read_bytes())
    receipt["response_sha256"] = archive.sha256(path.read_bytes())
    update_receipt(run, receipt)
    second = archive.adapt_archive(run)
    assert first.batch_id != second.batch_id
    assert first.rows[1].payload_hash != second.rows[1].payload_hash


def test_changes_after_validation_are_rejected(tmp_path, monkeypatch):
    run = native_fixture(tmp_path)
    inspect = archive.inspect_archive

    def inspect_then_change(directory):
        snapshot = inspect(directory)
        with (run / "summary.json").open("ab") as stream:
            stream.write(b" ")
        return snapshot

    monkeypatch.setattr(archive, "inspect_archive", inspect_then_change)
    with pytest.raises(ValueError, match="changed after validation"):
        archive.adapt_archive(run)


def test_shared_bronze_writer_accepts_api_batch_and_is_idempotent(tmp_path):
    from travel_intelligence.ingestion.bronze_writer import (
        LocalObjectStore,
        publish_bronze,
    )

    batch = archive.adapt_archive(native_fixture(tmp_path))
    store = LocalObjectStore(tmp_path / "store")
    first = publish_bronze(store, batch)
    second = publish_bronze(store, batch)
    assert first.status == "published"
    assert second.status == "already_published"
    assert first.row_count == second.row_count == 2
    assert "/open_meteo/daily_weather_api_v1/" in first.parquet_key


def test_wrong_expected_batch_blocks_client_creation(tmp_path, monkeypatch):
    script = Path(__file__).resolve().parents[2] / (
        "scripts/ingestion/weather_archive_publish.py"
    )
    spec = importlib.util.spec_from_file_location("archive_publish_under_test", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    def forbidden_client(*args, **kwargs):
        raise AssertionError("Mismatching PLAN must not create a MinIO client")

    monkeypatch.setitem(sys.modules, "minio", SimpleNamespace(Minio=forbidden_client))
    monkeypatch.setattr(sys, "argv", [
        "weather_archive_publish", "--run-directory", str(native_fixture(tmp_path)),
        "--execute-writes", "--expected-batch-id", "b_wrong",
    ])
    with pytest.raises(ValueError, match="Batch ID differs from PLAN"):
        module.main()
