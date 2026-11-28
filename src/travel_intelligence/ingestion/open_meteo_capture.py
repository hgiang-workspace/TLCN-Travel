"""Explicit archive capture with native JSON and request/response provenance."""

import hashlib
import json
import logging
import math
import re
import time
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

from .open_meteo_request import DAILY, ENDPOINT

MAX_BODY_BYTES = 8 * 1024 * 1024
logger = logging.getLogger(__name__)
FIXED_PARAMETERS = {
    "daily": ",".join(DAILY), "models": "era5",
    "temperature_unit": "celsius", "precipitation_unit": "mm",
    "timezone": "Asia/Ho_Chi_Minh", "timeformat": "iso8601",
}


def validate_plan(plan: dict, expected_plan_id: str) -> None:
    spec = plan.get("request_specification")
    if (
        plan.get("mode") != "PLAN" or plan.get("network_authorized") is not False
        or plan.get("writes_authorized") is not False or not isinstance(spec, dict)
        or spec.get("version") != "open-meteo-archive-request-plan-v1"
        or spec.get("endpoint") != ENDPOINT
    ):
        raise ValueError("Expected a read-only Open-Meteo archive request PLAN")
    actual = "sha256:" + hashlib.sha256(json.dumps(
        spec, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")).hexdigest()
    if actual != expected_plan_id or plan.get("plan_id") != expected_plan_id:
        raise ValueError("Open-Meteo plan ID differs from expected PLAN")
    points = spec.get("points")
    if (
        not isinstance(points, list) or not 1 <= len(points) <= 63
        or type(plan.get("request_count")) is not int
        or len(points) != plan["request_count"]
    ):
        raise ValueError("Invalid Open-Meteo request count")
    seen = set()
    for point in points:
        params = point["request_parameters"]
        if set(params) != set(FIXED_PARAMETERS) | {
            "latitude", "longitude", "start_date", "end_date",
        } or any(params[key] != value for key, value in FIXED_PARAMETERS.items()):
            raise ValueError("Unexpected Open-Meteo request parameters")
        lat, lon = float(params["latitude"]), float(params["longitude"])
        if (
            not math.isfinite(lat) or not math.isfinite(lon)
            or not -90 <= lat <= 90 or not -180 <= lon <= 180
            or lat != point["requested_latitude"]
            or lon != point["requested_longitude"]
            or not point["location_label_raw"].strip()
        ):
            raise ValueError("Invalid requested weather source point")
        start = date.fromisoformat(params["start_date"])
        end = date.fromisoformat(params["end_date"])
        if (
            start > end or params["start_date"] != plan["start_date"]
            or params["end_date"] != plan["end_date"]
            or (end - start).days + 1 != plan["expected_days_per_point"]
        ):
            raise ValueError("Open-Meteo date range differs from PLAN")
        url = ENDPOINT + "?" + urlencode(params)
        if point["request_url"] != url or url in seen:
            raise ValueError("Unexpected or duplicate Open-Meteo request URL")
        seen.add(url)


def validate_response(response: dict, params: dict) -> dict:
    if not isinstance(response, dict) or response.get("error"):
        raise ValueError("Open-Meteo returned an error or unexpected response")
    if (
        response.get("timezone") not in {"Asia/Ho_Chi_Minh", "Asia/Saigon"}
        or response.get("utc_offset_seconds") != 25200
    ):
        raise ValueError("Returned timezone/UTC offset differs from requested context")
    units = response.get("daily_units", {})
    if units.get("time") != "iso8601" or any(
        units.get(field) != ("mm" if field == "rain_sum" else "°C")
        for field in DAILY
    ):
        raise ValueError("Returned daily units differ from requested Celsius/mm")
    daily = response.get("daily")
    if not isinstance(daily, dict):
        raise ValueError("Missing daily weather arrays")
    start = date.fromisoformat(params["start_date"])
    end = date.fromisoformat(params["end_date"])
    expected = [
        (start + timedelta(days=index)).isoformat()
        for index in range((end - start).days + 1)
    ]
    if daily.get("time") != expected:
        raise ValueError("Returned dates are missing, duplicated or outside request")
    if any(
        not isinstance(daily.get(field), list) or len(daily[field]) != len(expected)
        for field in DAILY
    ):
        raise ValueError("Weather daily array lengths differ from date count")
    for index, day in enumerate(expected):
        values = [daily[field][index] for field in DAILY]
        if any(
            isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value) for value in values
        ):
            raise ValueError(f"Missing or nonfinite weather value: {day}")
        low, mean, high, rain = values
        if not low <= mean <= high or rain < 0:
            raise ValueError(f"Invalid source weather value range: {day}")
    for field, low, high in (("latitude", -90, 90), ("longitude", -180, 180)):
        value = response.get(field)
        if (
            isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value) or not low <= value <= high
        ):
            raise ValueError("Invalid returned weather grid coordinates")
    return {
        "request_context_matches": True, "source_units_verified": True,
        "date_timezone_verified": True, "day_count": len(expected),
        "first_date": expected[0], "last_date": expected[-1],
        "daily_units": units, "timezone": response["timezone"],
        "utc_offset_seconds": response["utc_offset_seconds"],
        "returned_latitude": response["latitude"],
        "returned_longitude": response["longitude"],
        "model_requested": params["models"],
        "model_verification_basis": "explicit_request_not_independent_model_audit",
    }


def fetch_raw(url: str, timeout: float) -> tuple:
    """One bounded request; retain server Retry-After guidance for the caller."""
    request = Request(url, headers={
        "Accept": "application/json", "User-Agent": "Travel-Intelligence/1.0",
    })
    try:
        with urlopen(request, timeout=timeout) as response:
            body = response.read(MAX_BODY_BYTES + 1)
            status, final_url = response.status, response.geturl()
            headers = {key.lower(): value for key, value in response.headers.items()}
    except HTTPError as exc:
        body = exc.read(MAX_BODY_BYTES + 1)
        status, final_url = exc.code, exc.geturl()
        headers = {key.lower(): value for key, value in exc.headers.items()}
        exc.close()
    if len(body) > MAX_BODY_BYTES:
        raise ValueError("Weather response exceeded capture size limit")
    return status, final_url, body, headers


def write_json(path: Path, value: dict) -> None:
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=True, indent=2)


def retry_delay(headers: dict, body: bytes, now: datetime) -> float | None:
    """Honor provider guidance; do not guess a reset for unknown quota errors."""
    value = headers.get("retry-after")
    if value is not None:
        try:
            seconds = float(value)
            if math.isfinite(seconds) and seconds >= 0:
                return seconds
        except ValueError:
            pass
        try:
            reset = parsedate_to_datetime(value)
            if reset.utcoffset() is not None:
                return max(0, (reset - now).total_seconds())
        except (ValueError, TypeError, OverflowError):
            pass
    try:
        reason = str(json.loads(body).get("reason", "")).lower()
    except (ValueError, AttributeError):
        return None
    if "minutely" in reason and "one minute" in reason:
        return 60.0
    return None


def read_capture_file(folder: Path, name: str) -> bytes:
    path = (folder / name).resolve()
    if not path.is_relative_to(folder.resolve()) or not path.is_file():
        raise ValueError("Capture file is missing or outside its point directory")
    return path.read_bytes()


def inspect_resume(run: Path, plan: dict, expected_plan_id: str) -> tuple:
    """Verify old captures before any new directory creation or network request."""
    run = run.resolve()
    previous = json.loads(read_capture_file(run, "request-plan.json"))
    validate_plan(previous, expected_plan_id)
    if previous["request_specification"] != plan["request_specification"]:
        raise ValueError("Resume run belongs to a different weather PLAN")
    recovered = {}
    cooldown = 0.0
    for index, point in enumerate(plan["request_specification"]["points"], 1):
        folder = run / f"point_{index:04d}"
        if not folder.exists():
            continue
        if not folder.resolve().is_relative_to(run):
            raise ValueError("Resume point directory escapes its run")
        metadata_paths = sorted(folder.glob("attempt_*-receipt.json"))
        if (folder / "receipt.json").exists():
            metadata_paths.append(folder / "receipt.json")
        # Also honor throttling recorded just before an interrupted retry wait.
        for metadata_path in metadata_paths:
            metadata = json.loads(read_capture_file(folder, metadata_path.name))
            if metadata.get("http_status") != 429:
                continue
            name = metadata.get("response_file", "response.json")
            if name != "response.json" and re.fullmatch(
                r"attempt_\d{4}-response\.json", name
            ) is None:
                raise ValueError("Unexpected throttled response filename")
            body = read_capture_file(folder, name)
            if hashlib.sha256(body).hexdigest() != metadata.get("response_sha256"):
                raise ValueError("Throttled response hash differs from receipt")
            retrieved = datetime.fromisoformat(metadata["retrieved_at_utc"])
            if retrieved.utcoffset() is None:
                raise ValueError("Resume retrieval time needs timezone")
            delay = retry_delay(metadata.get("response_headers", {}), body, retrieved)
            if delay is None:
                raise ValueError("Unknown rate-limit reset; inspect provider guidance")
            remaining = (
                retrieved + timedelta(seconds=delay) - datetime.now(timezone.utc)
            ).total_seconds()
            cooldown = max(cooldown, remaining)
        if not (folder / "receipt.json").exists():
            continue
        receipt_bytes = read_capture_file(folder, "receipt.json")
        receipt = json.loads(receipt_bytes)
        if receipt.get("response_verified") is not True:
            continue
        request_bytes = read_capture_file(folder, "request.json")
        request = json.loads(request_bytes)
        if (
            request.get("plan_id") != expected_plan_id
            or any(request.get(key) != value for key, value in point.items())
            or receipt.get("http_status") != 200
            or receipt.get("final_url") != point["request_url"]
            or receipt.get("location_label_raw") != point["location_label_raw"]
        ):
            raise ValueError("Resume request/receipt differs from planned point")
        body = read_capture_file(folder, "response.json")
        if hashlib.sha256(body).hexdigest() != receipt.get("response_sha256"):
            raise ValueError("Verified response hash differs from receipt")
        retrieved = datetime.fromisoformat(receipt["retrieved_at_utc"])
        if retrieved.utcoffset() is None:
            raise ValueError("Resume retrieval time needs timezone")
        validation = validate_response(json.loads(body), point["request_parameters"])
        files = {"request.json": request_bytes, "response.json": body}
        for path in folder.iterdir():
            if re.fullmatch(r"attempt_\d{4}-(response|receipt)\.json", path.name):
                files[path.name] = read_capture_file(folder, path.name)
        recovered[index] = {
            "files": files, "receipt_bytes": receipt_bytes, "receipt": receipt,
            "validation": validation, "origin": folder.as_posix(),
        }
    return recovered, max(0, cooldown)


def capture(
    plan_path: Path, expected_plan_id: str, output_root: Path,
    *, fetcher=None, timeout: float = 60, resume_run: Path | None = None,
    min_interval: float = 60, max_rate_retries: int = 2,
    max_retry_wait: float = 120, sleeper=None,
) -> dict:
    raw_plan = plan_path.read_bytes()
    plan = json.loads(raw_plan.decode("utf-8-sig"))
    validate_plan(plan, expected_plan_id)
    if not 0 < timeout <= 120:
        raise ValueError("Timeout must be within (0, 120] seconds")
    if (
        not 1 <= min_interval <= 3600 or not 0 <= max_rate_retries <= 3
        or not 1 <= max_retry_wait <= 3600
    ):
        raise ValueError("Invalid request pacing/retry bounds")
    fetcher = fetcher or fetch_raw
    sleeper = sleeper or time.sleep
    recovered, pause = inspect_resume(resume_run, plan, expected_plan_id) if (
        resume_run is not None
    ) else ({}, 0.0)
    if pause > max_retry_wait:
        raise ValueError("Provider cooldown exceeds wait bound; resume later")
    output_root.mkdir(parents=True, exist_ok=True)
    run = output_root / (
        datetime.now(timezone.utc).strftime("run_%Y%m%dT%H%M%S%fZ_") + uuid4().hex[:8]
    )
    run.mkdir()
    with (run / "request-plan.json").open("xb") as stream:
        stream.write(raw_plan)
    results = {}
    for index, saved in recovered.items():
        folder = run / f"point_{index:04d}"
        folder.mkdir()
        for name, body in saved["files"].items():
            with (folder / name).open("xb") as stream:
                stream.write(body)
        with (folder / "origin-receipt.json").open("xb") as stream:
            stream.write(saved["receipt_bytes"])
        reused = {
            **saved["receipt"], "point_directory": folder.as_posix(),
            "validation": saved["validation"], "response_verified": True,
            "reused": True, "reused_from": saved["origin"],
            "origin_receipt_sha256": hashlib.sha256(
                saved["receipt_bytes"]
            ).hexdigest(),
        }
        write_json(folder / "receipt.json", reused)
        results[index] = reused
    logger.info("Reusing %s verified points; %s pending", len(recovered),
                plan["request_count"] - len(recovered))
    interrupted = False
    try:
        for index, point in enumerate(plan["request_specification"]["points"], 1):
            if index in recovered:
                continue
            logger.info("Point %s/%s: %s", index, plan["request_count"],
                        point["location_label_raw"])
            folder = run / f"point_{index:04d}"
            folder.mkdir()
            request = {
                **point, "plan_id": expected_plan_id,
                "request_started_at_utc": datetime.now(timezone.utc).isoformat(),
            }
            write_json(folder / "request.json", request)
            result = {
                "location_label_raw": point["location_label_raw"],
                "point_directory": folder.as_posix(), "status": "failed",
                "response_verified": False, "reused": False,
            }
            attempts = []
            for attempt in range(1, max_rate_retries + 2):
                if pause > 0:
                    logger.info("Waiting %.1f seconds before request", pause)
                    sleeper(pause)
                pause = min_interval
                body = None
                again = False
                current = {"attempt": attempt, "response_verified": False}
                try:
                    fetched = fetcher(point["request_url"], timeout)
                    status, final_url, body = fetched[:3]
                    headers = fetched[3] if len(fetched) > 3 else {}
                    headers = {
                        key.lower(): value for key, value in headers.items()
                        if key.lower() in {"retry-after", "date"}
                    }
                    name = f"attempt_{attempt:04d}-response.json"
                    with (folder / name).open("xb") as stream:
                        stream.write(body)
                    retrieved = datetime.now(timezone.utc)
                    current.update(
                        http_status=status, final_url=final_url, response_file=name,
                        retrieved_at_utc=retrieved.isoformat(),
                        response_headers=headers,
                        response_sha256=hashlib.sha256(body).hexdigest(),
                    )
                    if final_url != point["request_url"]:
                        raise ValueError("Unexpected weather response redirect")
                    if status == 429:
                        delay = retry_delay(headers, body, retrieved)
                        again = (
                            delay is not None and delay <= max_retry_wait
                            and attempt <= max_rate_retries
                        )
                        current.update(
                            error="HTTP 429: provider rate limit",
                            retry_wait_seconds=delay, will_retry=again,
                        )
                        logger.warning("HTTP 429; provider delay=%s, retry=%s",
                                       delay, again)
                        if again:
                            pause = max(min_interval, delay)
                    elif status != 200:
                        raise ValueError(f"Unexpected HTTP status: {status}")
                    else:
                        validation = validate_response(
                            json.loads(body), point["request_parameters"],
                        )
                        current.update(response_verified=True, validation=validation)
                except Exception as exc:
                    current["error"] = f"{type(exc).__name__}: {exc}"
                write_json(folder / f"attempt_{attempt:04d}-receipt.json", current)
                attempts.append(current)
                if not again:
                    break
            result.update(current, attempts=attempts)
            if body is not None:
                with (folder / "response.json").open("xb") as stream:
                    stream.write(body)
                result["response_file"] = "response.json"
            if result["response_verified"]:
                result["status"] = "captured"
                logger.info("Point %s validated", index)
            write_json(folder / "receipt.json", result)
            results[index] = result
            if not result["response_verified"]:
                break
    except KeyboardInterrupt:
        interrupted = True
    ordered = [results[index] for index in sorted(results)]
    complete = (
        not interrupted and len(results) == plan["request_count"]
        and all(item["response_verified"] for item in ordered)
    )
    summary = {
        "mode": "CAPTURE", "network_authorized": True, "writes_authorized": True,
        "plan_id": expected_plan_id, "run_directory": run.as_posix(),
        "plan_report_sha256": hashlib.sha256(raw_plan).hexdigest(),
        "collector_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "requested_count": plan["request_count"],
        "captured_count": sum(item["response_verified"] for item in ordered),
        "reused_count": len(recovered),
        "downloaded_count": sum(
            item["response_verified"] and not item.get("reused", False)
            for item in ordered
        ),
        "resumed_from": resume_run.as_posix() if resume_run is not None else None,
        "min_interval_seconds": min_interval, "max_rate_retries": max_rate_retries,
        "complete": complete, "interrupted": interrupted,
        "ready_for_dashboard": False, "items": ordered,
        "note": "New native JSON batch only; existing CSV/Bronze/Silver not modified.",
    }
    write_json(run / "summary.json", summary)
    return summary
