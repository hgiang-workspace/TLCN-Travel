"""Preserve Foody values with approved source-schema policy, not row verification."""

import hashlib
import json
import math
from urllib.parse import urlsplit

SOURCE_POLICY = {
    "version": "foody-source-schema-v1",
    "rating_scale": 10.0,
    "currency": "VND",
    "scope": "platform_schema_verified_on_three_pages_not_each_record",
    "evidence": [
        "https://www.foody.vn/ho-chi-minh/moon-fast-food-mon-han-truong-chinh",
        "https://www.foody.vn/ho-chi-minh/jumbo-seafood-tran-hung-dao",
        "https://www.foody.vn/ho-chi-minh/com-tam-ba-ghien-khong-chi-nhanh-84-dang-van-ngu",
    ],
}


def stable_key(value):
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def numeric(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if math.isfinite(value) else None


def text(value):
    if not isinstance(value, str):
        return None
    return value.strip() or None


def map_record(record, build_id):
    payload = json.loads(record["payload_json"])
    if not isinstance(payload, dict):
        raise ValueError("Foody payload must be an object")
    try:
        parsed_url = urlsplit(payload.get("source_url") or "")
        trusted = (
            record.get("source_id") == "foody"
            and parsed_url.scheme in {"http", "https"}
            and parsed_url.hostname in {"foody.vn", "www.foody.vn"}
        )
    except (TypeError, ValueError):
        trusted = False
    quality = [] if trusted else ["PRICE_UNIT_UNVERIFIED", "RATING_SCALE_UNVERIFIED"]

    rating = numeric(payload.get("rating_avg"))
    low = numeric(payload.get("price_min"))
    high = numeric(payload.get("price_max"))
    latitude = numeric(payload.get("lat"))
    longitude = numeric(payload.get("lng"))

    if rating is None:
        quality.append("MISSING_OR_INVALID_RATING")
    elif trusted and not 0 <= rating <= SOURCE_POLICY["rating_scale"]:
        quality.append("RATING_OUT_OF_SCALE")

    if low is None or high is None:
        quality.append("MISSING_OR_INVALID_PRICE")
    elif low < 0 or high < low:
        quality.append("INVALID_PRICE_RANGE")

    if latitude is not None and not -90 <= latitude <= 90:
        latitude = None
        quality.append("INVALID_LATITUDE")
    if longitude is not None and not -180 <= longitude <= 180:
        longitude = None
        quality.append("INVALID_LONGITUDE")

    review_count = payload.get("review_count")
    if type(review_count) is not int or not 0 <= review_count <= 9223372036854775807:
        review_count = None
        quality.append("MISSING_OR_INVALID_REVIEW_COUNT")

    name = text(payload.get("name"))
    source_url = text(payload.get("source_url"))
    if name is None:
        quality.append("MISSING_NAME")
    if source_url is None:
        quality.append("MISSING_SOURCE_URL")

    source_key = stable_key(
        [
            record["source_id"],
            record["batch_id"],
            record["source_row_index"],
        ]
    )

    return {
        "observation_sk": stable_key(["foody_observation", source_key]),
        "silver_build_id": build_id,
        "source_record_sk": source_key,
        "bronze_batch_id": record["batch_id"],
        "bronze_manifest_key": record["manifest_key"],
        "source_row_index": record["source_row_index"],
        "name": name,
        "address": text(payload.get("address")),
        "province_raw": text(payload.get("province")),
        "city_raw": text(payload.get("city")),
        "district_raw": text(payload.get("district")),
        "entity_type_raw": text(payload.get("entity_type")),
        "latitude": latitude,
        "longitude": longitude,
        "rating_source": rating,
        "rating_scale": SOURCE_POLICY["rating_scale"] if trusted else None,
        "rating_scale_verified": trusted,
        "review_count": review_count,
        "price_min_source": low,
        "price_max_source": high,
        "currency": SOURCE_POLICY["currency"] if trusted else None,
        "price_unit_verified": trusted,
        "source_url": source_url,
        "source_payload_hash": record["payload_hash"],
        "quality_codes": quality,
    }
