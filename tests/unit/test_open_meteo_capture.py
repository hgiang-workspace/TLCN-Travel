"""Synthetic API responses only; injected fetchers never use the network."""

import hashlib
import json
from copy import deepcopy
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import urlencode

import pytest

from travel_intelligence.ingestion.open_meteo_capture import (
    FIXED_PARAMETERS,
    capture,
    inspect_resume,
    validate_plan,
    validate_response,
)
from travel_intelligence.ingestion.open_meteo_request import DAILY, ENDPOINT


def plan_hash(spec):
    return "sha256:" + hashlib.sha256(json.dumps(
        spec, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")).hexdigest()


def fixture_plan():
    params = {
        "latitude": "10.0", "longitude": "106.0",
        "start_date": "2020-01-01", "end_date": "2020-01-31",
        **FIXED_PARAMETERS,
    }
    spec = {
        "version": "open-meteo-archive-request-plan-v1", "endpoint": ENDPOINT,
        "points": [{
            "location_label_raw": "Fixture location", "reference_csv": "fixture.csv",
            "reference_csv_sha256": "a" * 64,
            "requested_latitude": 10.0, "requested_longitude": 106.0,
            "request_parameters": params,
            "request_url": ENDPOINT + "?" + urlencode(params),
        }],
    }
    return {
        "mode": "PLAN", "network_authorized": False, "writes_authorized": False,
        "request_specification": spec, "plan_id": plan_hash(spec),
        "request_count": 1, "start_date": "2020-01-01", "end_date": "2020-01-31",
        "expected_days_per_point": 31,
    }


def fixture_response():
    return {
        "timezone": "Asia/Ho_Chi_Minh", "utc_offset_seconds": 25200,
        "latitude": 10.25, "longitude": 106.25,
        "daily_units": {
            "time": "iso8601",
            **{field: "mm" if field == "rain_sum" else "°C" for field in DAILY},
        },
        "daily": {
            "time": [
                (date(2020, 1, 1) + timedelta(days=i)).isoformat() for i in range(31)
            ],
            "temperature_2m_min": [20.0] * 31,
            "temperature_2m_mean": [25.0] * 31,
            "temperature_2m_max": [30.0] * 31, "rain_sum": [0.0] * 31,
        },
    }


def test_validates_units_dates_and_distinct_returned_grid_coordinates():
    plan = fixture_plan()
    validate_plan(plan, plan["plan_id"])
    point = plan["request_specification"]["points"][0]
    result = validate_response(fixture_response(), point["request_parameters"])
    assert result["day_count"] == 31
    assert result["source_units_verified"] is True
    assert result["date_timezone_verified"] is True
    assert result["returned_latitude"] == 10.25
    assert point["requested_latitude"] == 10.0


def test_rejects_wrong_units_instead_of_assigning_defaults():
    plan = fixture_plan()
    response = fixture_response()
    response["daily_units"]["rain_sum"] = "inch"
    with pytest.raises(ValueError, match="daily units"):
        validate_response(response, plan["request_specification"]["points"][0][
            "request_parameters"
        ])


def test_rejects_missing_daily_dates():
    plan = fixture_plan()
    response = fixture_response()
    response["daily"]["time"].pop(1)
    with pytest.raises(ValueError, match="Returned dates"):
        validate_response(response, plan["request_specification"]["points"][0][
            "request_parameters"
        ])


def test_rejects_null_weather_values_instead_of_filling_zero():
    plan = fixture_plan()
    response = fixture_response()
    response["daily"]["rain_sum"][0] = None
    with pytest.raises(ValueError, match="Missing or nonfinite"):
        validate_response(response, plan["request_specification"]["points"][0][
            "request_parameters"
        ])


def test_wrong_expected_plan_stops_before_fetch_or_directory_creation(tmp_path):
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(fixture_plan()), encoding="utf-8-sig")

    def forbidden_fetch(*args):
        raise AssertionError("A mismatching plan must not call the API")

    output = tmp_path / "output"
    with pytest.raises(ValueError, match="plan ID differs"):
        capture(path, "sha256:" + "0" * 64, output, fetcher=forbidden_fetch)
    assert not output.exists()


@pytest.mark.parametrize("valid", [True, False])
def test_capture_keeps_native_response_and_validation_receipt(tmp_path, valid):
    plan = fixture_plan()
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan), encoding="utf-8-sig")
    response = fixture_response()
    if not valid:
        response["daily_units"]["rain_sum"] = "inch"
    native_bytes = json.dumps(response, ensure_ascii=False).encode("utf-8")

    def fake_fetch(url, timeout):
        assert timeout == 60
        return 200, url, native_bytes

    result = capture(path, plan["plan_id"], tmp_path / "output", fetcher=fake_fetch)
    assert result["complete"] is valid
    assert result["captured_count"] == int(valid)
    assert result["ready_for_dashboard"] is False
    folder = Path(result["items"][0]["point_directory"])
    assert (folder / "response.json").read_bytes() == native_bytes
    receipt = json.loads((folder / "receipt.json").read_text(encoding="utf-8"))
    assert receipt["response_verified"] is valid
    assert receipt["response_sha256"] == hashlib.sha256(native_bytes).hexdigest()
    request = json.loads((folder / "request.json").read_text(encoding="utf-8"))
    assert request["request_parameters"]["timezone"] == "Asia/Ho_Chi_Minh"
    assert path.read_text(encoding="utf-8-sig") == json.dumps(plan)


def test_rejects_another_host_even_with_a_matching_spec_hash():
    plan = fixture_plan()
    plan["request_specification"]["points"][0]["request_url"] = "https://example.com/"
    plan["plan_id"] = plan_hash(plan["request_specification"])
    with pytest.raises(ValueError, match="request URL"):
        validate_plan(plan, plan["plan_id"])


def test_minutely_429_waits_then_retries_and_preserves_both_bodies(tmp_path):
    plan = fixture_plan()
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan), encoding="utf-8")
    error = b'{"error":true,"reason":"Minutely limit. Try again in one minute."}'
    good = json.dumps(fixture_response()).encode()
    replies = iter([(429, error), (200, good)])
    waits = []

    def fake_fetch(url, timeout):
        status, body = next(replies)
        return status, url, body

    result = capture(
        path, plan["plan_id"], tmp_path / "output", fetcher=fake_fetch,
        sleeper=waits.append,
    )
    assert result["complete"] is True
    assert waits == [60]
    folder = Path(result["items"][0]["point_directory"])
    assert (folder / "attempt_0001-response.json").read_bytes() == error
    assert (folder / "response.json").read_bytes() == good
    assert len(result["items"][0]["attempts"]) == 2


def test_long_retry_after_stops_without_capping_the_server_wait(tmp_path):
    plan = fixture_plan()
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan), encoding="utf-8")
    calls, waits = [], []

    def fake_fetch(url, timeout):
        calls.append(url)
        return 429, url, b'{"error":true}', {"Retry-After": "3600"}

    result = capture(
        path, plan["plan_id"], tmp_path / "output", fetcher=fake_fetch,
        sleeper=waits.append,
    )
    assert result["complete"] is False
    assert len(calls) == 1
    assert waits == []
    assert result["items"][0]["retry_wait_seconds"] == 3600


def test_resume_verified_capture_without_network_or_changing_old_files(tmp_path):
    plan = fixture_plan()
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan), encoding="utf-8-sig")
    body = json.dumps(fixture_response()).encode()
    initial = capture(
        path, plan["plan_id"], tmp_path / "output",
        fetcher=lambda url, timeout: (200, url, body),
    )
    source = Path(initial["run_directory"])
    original = {p.name: p.read_bytes() for p in (source / "point_0001").iterdir()}

    def forbidden_fetch(*args):
        raise AssertionError("Verified points must not be downloaded again")

    result = capture(
        path, plan["plan_id"], tmp_path / "output", fetcher=forbidden_fetch,
        resume_run=source,
    )
    assert result["complete"] is True
    assert result["captured_count"] == result["reused_count"] == 1
    assert result["downloaded_count"] == 0
    assert Path(result["run_directory"]) != source
    after = {p.name: p.read_bytes() for p in (source / "point_0001").iterdir()}
    assert after == original
    folder = Path(result["items"][0]["point_directory"])
    assert (folder / "response.json").read_bytes() == body


def test_resume_detects_corrupted_verified_response_before_side_effects(tmp_path):
    plan = fixture_plan()
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan), encoding="utf-8")
    body = json.dumps(fixture_response()).encode()
    initial = capture(
        path, plan["plan_id"], tmp_path / "output",
        fetcher=lambda url, timeout: (200, url, body),
    )
    source = Path(initial["run_directory"])
    (source / "point_0001/response.json").write_bytes(body + b" ")
    new_output = tmp_path / "new-output"
    with pytest.raises(ValueError, match="Verified response hash differs"):
        capture(path, plan["plan_id"], new_output, resume_run=source)
    assert not new_output.exists()


def test_partial_resume_fetches_only_the_missing_point(tmp_path):
    plan = fixture_plan()
    second = deepcopy(plan["request_specification"]["points"][0])
    second["location_label_raw"] = "Second fixture location"
    second["requested_latitude"] = 11.0
    second["request_parameters"]["latitude"] = "11.0"
    second["request_url"] = ENDPOINT + "?" + urlencode(second["request_parameters"])
    plan["request_specification"]["points"].append(second)
    plan["request_count"] = 2
    plan["plan_id"] = plan_hash(plan["request_specification"])
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan), encoding="utf-8")
    body = json.dumps(fixture_response()).encode()
    error = b'{"error":true,"reason":"Minutely limit. Try again in one minute."}'
    replies = iter([(200, body), (429, error)])

    def initial_fetch(url, timeout):
        status, data = next(replies)
        return status, url, data

    initial = capture(
        path, plan["plan_id"], tmp_path / "output", fetcher=initial_fetch,
        max_rate_retries=0, sleeper=lambda seconds: None,
    )
    assert initial["complete"] is False
    assert initial["captured_count"] == 1
    source = Path(initial["run_directory"])
    recovered, cooldown = inspect_resume(source, plan, plan["plan_id"])
    assert len(recovered) == 1
    assert 0 < cooldown <= 60
    calls = []

    def resumed_fetch(url, timeout):
        calls.append(url)
        return 200, url, body

    result = capture(
        path, plan["plan_id"], tmp_path / "output", fetcher=resumed_fetch,
        resume_run=source, sleeper=lambda seconds: None,
    )
    assert calls == [second["request_url"]]
    assert result["complete"] is True
    assert result["captured_count"] == 2
    assert result["reused_count"] == result["downloaded_count"] == 1
