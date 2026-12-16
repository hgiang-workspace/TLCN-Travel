"""One current Vexere observation snapshot, with existing route/quality rules."""

import json
from collections import Counter

from scripts.ingestion.review_vexere_routes import (
    clean_records,
    screen_crosswalk_bus,
    screen_nonbus,
)
from scripts.silver.vexere_mapping import map_record, stable_key
from travel_intelligence.ingestion.vexere_geography import FIELDS, ROLE, VERSION

SCREENING_METHODS = {
    "bus": "automated_ordered_stop_crosswalk_v4",
    "train": "automated_ordered_stops_exact_destination_v3",
    "flight": "automated_ordered_stops_exact_destination_v3",
}
COLUMNS = (
    "offer_sk",
    "requested_origin",
    "requested_destination",
    *FIELDS,
    "pickup_raw",
    "dropoff_raw",
    "transport_type",
    "operator_name",
    "vehicle_type",
    "departure_time_raw",
    "arrival_time_raw",
    "departure_date",
    "collected_at_utc",
    "price_vnd",
    "duration_min",
    "source_url",
    "route_screening_status",
    "quality_codes",
)


def normalize_transport(records, raw_hash, provinces, destinations, crosswalk):
    rows, seen, fingerprints = [], set(), set()
    reasons = Counter()
    geography = Counter()
    for record in records:
        if (
            record["source_id"] != "vexere"
            or record["record_type"] != "transport_offer"
        ):
            raise ValueError("Expected a Vexere transport_offer Bronze snapshot")
        position = record["source_row_index"]
        if type(position) is not int or position < 0 or position in seen:
            raise ValueError("Duplicate/invalid Vexere source row index")
        seen.add(position)
        payload = json.loads(record["payload_json"])
        meta = payload.get("geography_mapping", {})
        if payload.get("geography_role") != ROLE or meta.get("version") != VERSION:
            raise ValueError("Select the enriched Vexere Bronze manifest")
        if meta.get("raw_input_sha256") != raw_hash or not meta.get("fingerprint"):
            raise ValueError(
                "Vexere geography provenance differs from the raw snapshot"
            )
        fingerprints.add(meta["fingerprint"])
        for endpoint in ("origin", "destination"):
            if any(
                f"{endpoint}_{field}_id" not in payload
                for field in ("province", "destination")
            ):
                raise ValueError("Vexere Bronze lacks geography ID fields")
            pid, did = (
                payload[f"{endpoint}_province_id"],
                payload[f"{endpoint}_destination_id"],
            )
            if pid is not None and (type(pid) is not str or pid not in provinces):
                raise ValueError("Unknown Vexere province ID")
            if did is not None and (
                type(did) is not int
                or did not in destinations
                or destinations[did] != pid
            ):
                raise ValueError("Unknown/conflicting Vexere destination ID")
            geography[f"{endpoint}_province_missing"] += pid is None
            geography[f"{endpoint}_destination_missing"] += did is None
        cleaned, _ = clean_records([payload])
        value = cleaned[0]
        row = map_record(record, "", payload=value)
        pickup, dropoff = row["pickup_raw"], row["dropoff_raw"]
        accepted, reason = False, "missing_ordered_source_stops"
        if row["transport_type"] == "bus" and pickup and dropoff:
            accepted, reason, _ = screen_crosswalk_bus(
                value, pickup, dropoff, crosswalk
            )
        elif row["transport_type"] in {"train", "flight"}:
            accepted = screen_nonbus(value)
            reason = (
                "ordered_source_station_names"
                if accepted
                else "stops_require_geographic_review"
            )
        row["route_screening_status"] = "accepted" if accepted else "unresolved"
        if accepted:
            row["quality_codes"].remove("ROUTE_UNRESOLVED")
        if row["transport_type"] not in SCREENING_METHODS:
            row["quality_codes"].append("INVALID_TRANSPORT_TYPE")
        for field, code in (
            ("requested_origin", "MISSING_ORIGIN"),
            ("requested_destination", "MISSING_DESTINATION"),
        ):
            if not isinstance(row[field], str) or not row[field].strip():
                row[field] = None
                row["quality_codes"].append(code)
        row["offer_sk"] = stable_key(f"vexere-observation|{raw_hash}|{position}")
        row.update({field: payload[field] for field in FIELDS})
        rows.append({field: row[field] for field in COLUMNS})
        reasons[reason] += 1
    if not rows or seen != set(range(len(rows))) or len(fingerprints) != 1:
        raise ValueError("Expected one complete nonempty Vexere snapshot")
    return rows, {
        "input_rows": len(rows),
        "route_statuses": dict(Counter(r["route_screening_status"] for r in rows)),
        "quality_codes": dict(
            Counter(code for r in rows for code in r["quality_codes"])
        ),
        "eligible_api_rows": sum(
            r["route_screening_status"] == "accepted" and not r["quality_codes"]
            for r in rows
        ),
        "screening_methods": SCREENING_METHODS,
        "screening_reasons": dict(reasons),
        "geography": dict(geography),
        "geography_fingerprint": next(iter(fingerprints)),
    }
