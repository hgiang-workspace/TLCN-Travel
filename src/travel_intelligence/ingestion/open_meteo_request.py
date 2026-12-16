"""Build an explicit new Open-Meteo archive request PLAN; never call the API."""

import calendar
import hashlib
import json
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import urlencode

from .weather import inspect_weather

ENDPOINT = "https://archive-api.open-meteo.com/v1/archive"
DAILY = (
    "temperature_2m_min",
    "temperature_2m_mean",
    "temperature_2m_max",
    "rain_sum",
)


def build_request_plan(input_dir: Path, limit_locations: int = 1) -> dict:
    """Reuse source coordinates, not their unknown units/model/date context."""
    if type(limit_locations) is not int or limit_locations < 1:
        raise ValueError("limit-locations must be positive")
    inventory = inspect_weather(input_dir)
    if not inventory["data_checks_passed"]:
        raise ValueError("Weather coordinate inventory has validation issues")
    profiles = inventory["input_files"]
    # Use complete months within the date coverage common to all source files.
    start = max(date.fromisoformat(item["first_date"]) for item in profiles)
    if start.day != 1:
        start = date(start.year + start.month // 12, start.month % 12 + 1, 1)
    end = min(date.fromisoformat(item["last_date"]) for item in profiles)
    if end.day != calendar.monthrange(end.year, end.month)[1]:
        end = end.replace(day=1) - timedelta(days=1)
    if start > end:
        raise ValueError("No complete month in common weather source coverage")

    points = []
    for item in profiles[:limit_locations]:
        labels, coordinates = item["location_labels"], item["coordinates"]
        if len(labels) != 1 or len(coordinates) != 1:
            raise ValueError("Expected one source label/coordinate pair per file")
        latitude, longitude = coordinates[0]
        parameters = {
            "latitude": str(latitude),
            "longitude": str(longitude),
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "daily": ",".join(DAILY),
            "models": "era5",
            "temperature_unit": "celsius",
            "precipitation_unit": "mm",
            "timezone": "Asia/Ho_Chi_Minh",
            "timeformat": "iso8601",
        }
        points.append(
            {
                "location_label_raw": labels[0],
                "requested_latitude": latitude,
                "requested_longitude": longitude,
                "reference_csv": item["file"],
                "reference_csv_sha256": item["sha256"],
                "request_parameters": parameters,
                "request_url": ENDPOINT + "?" + urlencode(parameters),
            }
        )
    return request_plan(points, start, end, inventory["input_sha256"], len(profiles))


def request_plan(points, start, end, inventory_sha256, available_points):
    specification = {
        "version": "open-meteo-archive-request-plan-v1",
        "reference_inventory_sha256": inventory_sha256,
        "endpoint": ENDPOINT,
        "points": points,
    }
    plan_id = (
        "sha256:"
        + hashlib.sha256(
            json.dumps(
                specification,
                ensure_ascii=True,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()
    )
    return {
        "mode": "PLAN",
        "network_authorized": False,
        "writes_authorized": False,
        "plan_id": plan_id,
        "purpose": "new_collection_not_reconstruction_of_old_request_metadata",
        "available_source_points": available_points,
        "request_count": len(points),
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "expected_days_per_point": (end - start).days + 1,
        "model_requested": "era5",
        "temperature_unit_requested": "celsius",
        "rain_unit_requested": "mm",
        "timezone_requested": "Asia/Ho_Chi_Minh",
        "request_specification": specification,
        "response_metadata_to_preserve": [
            "request_url",
            "request_parameters",
            "retrieved_at_utc",
            "raw_response_bytes",
            "response_sha256",
            "daily_units",
            "timezone",
            "utc_offset_seconds",
            "latitude",
            "longitude",
        ],
        "response_verified": False,
        "ready_for_dashboard": False,
        "note": (
            "PLAN constructs URLs only. No request sent or file written. "
            "New response units, timezone, dates and daily arrays must be checked "
            "before use. Preserve requested coordinates and returned grid "
            "coordinates separately. Existing Bronze/Silver stays unchanged."
        ),
    }


def point_request_plan(target, start, end, reference_csv):
    """Build one missing-date request using the existing native capture contract."""
    path = Path(reference_csv)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    params = {
        "latitude": str(target["latitude"]),
        "longitude": str(target["longitude"]),
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "daily": ",".join(DAILY),
        "models": "era5",
        "temperature_unit": "celsius",
        "precipitation_unit": "mm",
        "timezone": "Asia/Ho_Chi_Minh",
        "timeformat": "iso8601",
    }
    point = {
        "location_label_raw": target["location_label_raw"],
        "requested_latitude": target["latitude"],
        "requested_longitude": target["longitude"],
        "reference_csv": path.as_posix(),
        "reference_csv_sha256": digest,
        "request_parameters": params,
        "request_url": ENDPOINT + "?" + urlencode(params),
    }
    return request_plan([point], start, end, digest, 1)
