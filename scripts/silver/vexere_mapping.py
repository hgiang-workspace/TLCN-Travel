"""Map pinned Bronze records without inferring geography."""

import hashlib
import json
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from scripts.ingestion.review_vexere_routes import (
    clean_records,
    extract_bus_stops,
    extract_nonbus_stops,
    record_sha256,
)


def apply_screening(records, decisions, build_id, offer_manifest_key):
    """Bind automated decisions to cleaned source payloads, never row order."""
    by_index = {}
    for decision in decisions:
        if decision.get("source_offer_manifest_key") != offer_manifest_key:
            raise ValueError("Vexere decision is pinned to a different offer manifest")
        index = decision["source_row_index"]
        if type(index) is not int or index in by_index:
            raise ValueError("Invalid/duplicate decision index")
        if decision.get("status") not in {"accepted", "rejected", "unresolved"}:
            raise ValueError("Invalid screening status")
        if not decision.get("basis") or not decision.get("review_method"):
            raise ValueError("Missing decision provenance")
        by_index[index] = decision
    if set(by_index) != {r["source_row_index"] for r in records}:
        raise ValueError("Decision coverage differs from Bronze")
    mapped = []
    cleaned, _ = clean_records(json.loads(record["payload_json"]) for record in records)
    for record, payload in zip(records, cleaned, strict=True):
        decision = by_index[record["source_row_index"]]
        if record_sha256(payload) != decision["record_sha256"]:
            raise ValueError(f"Decision hash mismatch: {record['source_row_index']}")
        row = map_record(record, build_id, payload=payload)
        row["route_screening_status"] = decision["status"]
        row["route_screening_method"] = decision["review_method"]
        if decision["status"] != "unresolved":
            row["quality_codes"] = [
                c for c in row["quality_codes"] if c != "ROUTE_UNRESOLVED"
            ]
        if decision["status"] == "rejected":
            row["quality_codes"].append("ROUTE_REJECTED")
        mapped.append(row)
    return mapped


def stable_key(value):
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()


def parse_date(value):
    try:
        return datetime.strptime(value, "%d-%m-%Y").date()
    except (TypeError, ValueError):
        return None


def map_record(record, build_id, *, payload=None):
    if payload is None:
        payload = json.loads(record["payload_json"])
    quality = ["ROUTE_UNRESOLVED"]

    stops = (
        extract_nonbus_stops(payload)
        if payload.get("transport_type") in {"flight", "train"}
        else extract_bus_stops(payload)
    )
    if not all(stops):
        quality.append("STOP_EXTRACTION_UNRESOLVED")

    try:
        value = payload.get("price_vnd")
        if isinstance(value, bool):
            raise ValueError()
        price = Decimal(str(value))
        if not price.is_finite() or price <= 0:
            raise ValueError()
        if price != price.quantize(Decimal("0.01")):
            raise ValueError()
        if price >= Decimal("10000000000000000"):
            raise ValueError()
    except (InvalidOperation, ValueError):
        price = None
        quality.append("INVALID_PRICE")

    duration = payload.get("duration_min")
    if type(duration) is not int or duration <= 0 or duration > 2147483647:
        duration = None
        quality.append("INVALID_DURATION")

    departure_date = parse_date(payload.get("departure_date"))
    crawl_date = parse_date(payload.get("crawl_date"))
    if departure_date is None:
        quality.append("INVALID_DEPARTURE_DATE")
    if crawl_date is None:
        quality.append("INVALID_CRAWL_DATE")

    collected_raw = payload.get("collected_at")
    collected = None
    try:
        parsed = datetime.fromisoformat(collected_raw.replace("Z", "+00:00"))
        if parsed.utcoffset() is None:
            raise ValueError()
        collected = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    except (AttributeError, TypeError, ValueError):
        quality.append("INVALID_COLLECTION_TIMESTAMP")

    operator = payload.get("operator_name")
    if not operator or operator == "Unknown":
        operator = None
        quality.append("MISSING_OPERATOR")

    identity = json.dumps(
        [
            record["source_id"],
            record["batch_id"],
            record["source_row_index"],
        ],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    source_key = stable_key(identity)

    return {
        "offer_sk": stable_key("vexere_offer|" + source_key),
        "silver_build_id": build_id,
        "source_record_sk": source_key,
        "bronze_batch_id": record["batch_id"],
        "bronze_manifest_key": record["manifest_key"],
        "source_row_index": record["source_row_index"],
        "requested_origin": payload.get("origin"),
        "requested_destination": payload.get("destination"),
        "pickup_raw": stops[0],
        "dropoff_raw": stops[1],
        "operator_name": operator,
        "transport_type": payload.get("transport_type"),
        "vehicle_type": payload.get("vehicle_type"),
        "departure_time_raw": payload.get("departure_time"),
        "arrival_time_raw": payload.get("arrival_time"),
        "departure_date_raw": payload.get("departure_date"),
        "departure_date": departure_date,
        "crawl_date_raw": payload.get("crawl_date"),
        "crawl_date": crawl_date,
        "collected_at_raw": collected_raw,
        "collected_at_utc": collected,
        "price_vnd": price,
        "duration_min": duration,
        "source_card_text": payload.get("source_card_text"),
        "source_url": payload.get("source_url"),
        "route_screening_status": "unresolved",
        "route_screening_method": "not_applied",
        "quality_codes": quality,
    }
