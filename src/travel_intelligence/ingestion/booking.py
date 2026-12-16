"""Booking property observations in the existing immutable Bronze v2 contract."""

import csv
import hashlib
import json
import re
from collections import defaultdict
from datetime import datetime
from inspect import getfile
from pathlib import Path
from urllib.parse import urlsplit

from pydantic import ValidationError

from travel_intelligence.common.configuration import CONFIG_ROOT
from travel_intelligence.silver.province import (
    PROVINCE_RULE_PATH,
    _lookup_key,
    load_travel_geography_taxonomy,
)

from .adapters import (
    BronzeAdapterResult,
    BronzeRow,
    ValidationIssue,
    _ingested_timestamp,
    batch_id_for,
    canonical_json,
    payload_hash,
)
from .json_snapshot import read_json_snapshot

VERSION = "booking-property-observation-v1"
ROLE = "search_target_not_verified_property_location"


def load_booking_geography():
    paths = (
        CONFIG_ROOT / "geography/province.csv",
        CONFIG_ROOT / "geography/destination.csv",
        CONFIG_ROOT.parent / PROVINCE_RULE_PATH,
        Path(getfile(load_travel_geography_taxonomy)),
    )
    raw = [p.read_bytes() for p in paths]
    fingerprint = hashlib.sha256(VERSION.encode() + b"\0" + b"\0".join(raw)).hexdigest()
    provinces = [
        r
        for r in csv.DictReader(raw[0].decode("utf-8-sig").splitlines())
        if not r["valid_to"].strip()
    ]
    province_ids = {r["province_id"] for r in provinces}
    if not province_ids or len(province_ids) != len(provinces):
        raise ValueError(
            "Booking province catalog is empty or has duplicate active IDs"
        )
    destinations = defaultdict(list)
    seen = set()
    for row in csv.DictReader(raw[1].decode("utf-8-sig").splitlines()):
        did = int(row["destination_id"])
        if did <= 0 or did in seen or row["province_id"] not in province_ids:
            raise ValueError(
                "Booking destination catalog has invalid IDs or province links"
            )
        seen.add(did)
        destinations[_lookup_key(row["name"])].append((row["province_id"], did))
    taxonomy = load_travel_geography_taxonomy(paths[2])
    names, mappings = {}, {}
    for scope in taxonomy.geographies:
        names[scope.geo_id] = scope.geo_name
        matches = destinations[_lookup_key(scope.geo_name)]
        mappings[scope.geo_id] = matches[0] if len(matches) == 1 else (None, None)
    return names, mappings, {"version": VERSION, "fingerprint": fingerprint}


def canonical_property_url(url):
    parsed = urlsplit(url)
    if parsed.scheme != "https" or parsed.netloc not in {
        "www.booking.com",
        "booking.com",
    }:
        raise ValueError("Booking source URL must be HTTPS on Booking.com")
    path = parsed.path.rstrip("/")
    if not path.startswith("/hotel/") or not path.endswith(".html"):
        raise ValueError("Booking source URL must identify a hotel")
    path = re.sub(r"\.[a-z]{2}(?:-[a-z]{2})?\.html$", ".html", path, flags=re.I)
    return "https://www.booking.com" + path


def adapt_booking(
    path: str | Path, *, ingested_at: datetime | None = None, geography=None
):
    from ingestion.schemas.booking_raw_schema import BookingCommentRecord

    records, raw = read_json_snapshot(path)
    names, mappings, metadata = geography or load_booking_geography()
    logic = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    schema_path = Path(getfile(BookingCommentRecord))
    schema_hash = hashlib.sha256(schema_path.read_bytes()).hexdigest()
    batch = batch_id_for(
        raw, "booking", f"{VERSION}:{metadata['fingerprint']}:{logic}:{schema_hash}"
    )
    ingested = _ingested_timestamp(ingested_at)
    rows, errors, warnings = [], [], []
    seen, nested = set(), 0
    for position, record in enumerate(records):
        try:
            if not isinstance(record.get("reviews"), list):
                raise ValueError(
                    "Booking reviews must be an array, empty if none collected"
                )
            model = BookingCommentRecord.model_validate_json(
                json.dumps(record), strict=True
            )
            if record.get("source") != "booking" or not model.record_id.strip():
                raise ValueError("Booking source and nonempty record_id are required")
            if model.record_id in seen:
                raise ValueError("Duplicate record_id in Booking snapshot")
            if model.stay.checkout <= model.stay.checkin:
                raise ValueError("Booking checkout must be after checkin")
            if model.scraped_at.utcoffset() is None:
                raise ValueError("Booking scraped_at must include a timezone")
            canonical = canonical_property_url(model.source_url)
            if model.canonical_url != canonical:
                raise ValueError("Booking canonical_url does not match source_url")
            for field in ("images", "reviews"):
                entries = record.get(field, [])
                indices = [item["index"] for item in entries]
                if len(indices) != len(set(indices)):
                    raise ValueError(f"Duplicate index in Booking {field}")
            for field, expected in (
                ("images_downloaded", model.images_downloaded),
                ("review_count", model.review_count),
            ):
                if field in record and (
                    type(record[field]) is not int or record[field] != expected
                ):
                    raise ValueError(
                        f"Booking {field} differs from its collected array"
                    )
            source_scope = model.province_id
            if source_scope in names and _lookup_key(model.province) != _lookup_key(
                names[source_scope]
            ):
                raise ValueError("Booking search scope ID and province label disagree")
            pid, did = mappings.get(source_scope, (None, None))
            if pid is None or did is None:
                warnings.append(
                    ValidationIssue("unmapped_search_scope", source_scope, position)
                )
            payload = {
                **record,
                "province_id_raw": source_scope,
                "province_id": pid,
                "destination_id": did,
                "province_role": ROLE,
                "geography_mapping": metadata,
            }
            encoded = canonical_json(payload)
        except (ValueError, TypeError, KeyError, ValidationError) as error:
            code = (
                "duplicate_record_id"
                if record.get("record_id") in seen
                else "invalid_booking_record"
            )
            errors.append(
                ValidationIssue(
                    code,
                    f"Invalid Booking record ({type(error).__name__}): "
                    + str(error).splitlines()[0],
                    position,
                )
            )
            continue
        seen.add(model.record_id)
        if model.status != "ok":
            warnings.append(ValidationIssue("crawler_status", model.status, position))
        rows.append(
            BronzeRow(
                source_row_index=position,
                source_id="booking",
                record_type="property_observation",
                source_record_id=model.record_id,
                source_uri=canonical,
                batch_id=batch,
                ingested_at=ingested,
                source_collected_at_raw=record["scraped_at"],
                source_file=str(Path(path).resolve()),
                payload_hash=payload_hash(payload),
                payload_json=encoded,
            )
        )
        nested += len(record.get("reviews", []))
    return BronzeAdapterResult(
        source_id="booking",
        record_type="property_observation",
        nested_field="reviews",
        source_file=str(Path(path).resolve()),
        input_records=len(records),
        accepted_records=len(rows),
        rejected_records=len(errors),
        nested_review_count=nested,
        warnings=tuple(warnings),
        errors=tuple(errors),
        batch_id=batch,
        input_sha256=hashlib.sha256(raw).hexdigest(),
        rows=tuple(rows),
    )
