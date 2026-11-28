"""Map native API weather into the existing source-point daily Silver schema."""

import json
import math
import re
from datetime import date, datetime, timedelta
from urllib.parse import parse_qsl, urlsplit

from travel_intelligence.ingestion.open_meteo_capture import FIXED_PARAMETERS
from travel_intelligence.ingestion.open_meteo_request import DAILY, ENDPOINT
from travel_intelligence.ingestion.tripadvisor import payload_hash
from travel_intelligence.ingestion.weather_archive import (
    RECORD_TYPE,
    SOURCE_ID,
    VERSION,
)

from .weather import digest


def number(value, field: str) -> float:
    if (
        isinstance(value, bool) or not isinstance(value, (int, float))
        or not math.isfinite(value)
    ):
        raise ValueError(f"Invalid native weather number: {field}")
    return float(value)


def map_record(record: dict, build_id: str) -> dict:
    if record["source_id"] != SOURCE_ID or record["record_type"] != RECORD_TYPE:
        raise ValueError("Expected native API weather Bronze record type")
    payload = json.loads(record["payload_json"])
    if payload_hash(payload) != record["payload_hash"]:
        raise ValueError("Native weather payload hash mismatch")
    if (
        payload.get("adapter_version") != VERSION
        or payload.get("geography_mapping_applied") is not False
    ):
        raise ValueError("Unsupported native weather provenance")
    index = record["source_row_index"]
    if type(index) is not int or index < 0:
        raise ValueError("Invalid Bronze weather row index")
    if re.fullmatch(r"point_\d{4}/response\.json", record["source_file"]) is None:
        raise ValueError("Invalid native response file locator")
    request = payload["request_context"]
    response = payload["response_context"]
    params = request["request_parameters"]
    if set(params) != set(FIXED_PARAMETERS) | {
        "latitude", "longitude", "start_date", "end_date",
    } or any(params[key] != value for key, value in FIXED_PARAMETERS.items()):
        raise ValueError("Unexpected native weather request parameters")
    url = request["request_url"]
    parsed = urlsplit(url)
    pairs = parse_qsl(parsed.query, keep_blank_values=True)
    if (
        f"{parsed.scheme}://{parsed.netloc}{parsed.path}" != ENDPOINT
        or parsed.fragment or len(pairs) != len(params) or dict(pairs) != params
        or record["source_uri"] != url
    ):
        raise ValueError("Weather request URL differs from its pinned parameters")
    label = request["location_label_raw"]
    if (
        not isinstance(label, str) or not label.strip()
        or payload["location_label_raw"] != label
    ):
        raise ValueError("Native weather source label mismatch")
    latitude = number(request["requested_latitude"], "requested_latitude")
    longitude = number(request["requested_longitude"], "requested_longitude")
    grid_lat = number(response["latitude"], "returned_latitude")
    grid_lon = number(response["longitude"], "returned_longitude")
    if (
        not -90 <= latitude <= 90 or not -180 <= longitude <= 180
        or not -90 <= grid_lat <= 90 or not -180 <= grid_lon <= 180
        or float(params["latitude"]) != latitude
        or float(params["longitude"]) != longitude
    ):
        raise ValueError("Invalid requested/returned weather coordinates")
    start, end = date.fromisoformat(params["start_date"]), date.fromisoformat(
        params["end_date"]
    )
    raw = payload["source_api_day"]
    if set(raw) != {"date", *DAILY}:
        raise ValueError("Unexpected native daily weather fields")
    day = date.fromisoformat(raw["date"])
    array_index = payload["source_array_index"]
    if (
        day.isoformat() != raw["date"] or not start <= day <= end
        or type(array_index) is not int or array_index != (day - start).days
    ):
        raise ValueError("Native daily date/array index differs from request range")
    units = response["daily_units"]
    if units.get("time") != "iso8601" or any(
        units.get(field) != ("mm" if field == "rain_sum" else "°C") for field in DAILY
    ):
        raise ValueError("Native response units are not verified Celsius/mm")
    if (
        response["timezone"] not in {"Asia/Ho_Chi_Minh", "Asia/Saigon"}
        or response["utc_offset_seconds"] != 25200
    ):
        raise ValueError("Native response date timezone differs from request")
    expected_validation = {
        "request_context_matches": True, "source_units_verified": True,
        "date_timezone_verified": True, "day_count": (end - start).days + 1,
        "first_date": params["start_date"], "last_date": params["end_date"],
        "daily_units": units, "timezone": response["timezone"],
        "utc_offset_seconds": response["utc_offset_seconds"],
        "returned_latitude": response["latitude"],
        "returned_longitude": response["longitude"],
        "model_requested": params["models"],
        "model_verification_basis": "explicit_request_not_independent_model_audit",
    }
    if response["validation"] != expected_validation:
        raise ValueError("Native response validation metadata differs from context")
    collected = response["retrieved_at_utc"]
    if (
        not isinstance(collected, str)
        or record["source_collected_at_raw"] != collected
        or datetime.fromisoformat(collected).utcoffset() != timedelta(0)
    ):
        raise ValueError("Missing or inconsistent UTC source collection timestamp")
    body_hash = response["response_sha256"]
    point_hash = digest({
        "label": label, "request_parameters": params,
    }).removeprefix("sha256:")
    if (
        re.fullmatch(r"[0-9a-f]{64}", body_hash) is None
        or payload["source_point_key"] != point_hash
        or record["source_record_id"] != f"api:{point_hash}:{body_hash}:{array_index}"
    ):
        raise ValueError("Native weather request-point/body/day locator mismatch")
    low, mean, high, rain = (number(raw[field], field) for field in DAILY)
    if not low <= mean <= high or rain < 0:
        raise ValueError("Invalid native temperature order or negative rain")
    source_key = digest([record["source_id"], record["batch_id"], index])
    return {
        "observation_sk": digest(["weather_daily_observation", source_key]),
        "silver_build_id": build_id, "source_record_sk": source_key,
        "bronze_batch_id": record["batch_id"],
        "bronze_manifest_key": record["manifest_key"],
        "source_row_index": index, "source_payload_hash": record["payload_hash"],
        "source_file": record["source_file"], "source_uri": url,
        # Same meaning/identity as the CSV table: requested source point.
        # Returned model-grid coordinates stay in the pinned Bronze payload.
        "source_point_sk": digest([
            "weather_source_point", label.strip(), latitude, longitude,
        ]),
        "location_label_raw": label, "latitude": latitude, "longitude": longitude,
        "source_date_raw": raw["date"], "source_date": day,
        "temperature_2m_min_source": low, "temperature_2m_mean_source": mean,
        "temperature_2m_max_source": high, "rain_sum_source": rain,
        "temperature_unit": units["temperature_2m_mean"],
        "rain_unit": units["rain_sum"], "source_timezone": response["timezone"],
        "source_collected_at_raw": collected,
        "units_verified": True, "date_timezone_verified": True, "quality_codes": [],
    }
