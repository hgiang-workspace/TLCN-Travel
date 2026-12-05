"""Conservative source-text screening, not canonical geographic verification."""

import argparse
import csv
import hashlib
import io
import json
import re
import unicodedata
from collections import Counter
from pathlib import Path
from urllib.parse import urlparse


def card_duration(text):
    if not isinstance(text, str):
        return None
    pattern = re.compile(
        r"^(?:(\d+)\s*(?:ngày|days?)\s*)?"
        r"(?:(\d+)\s*(?:giờ|hours?|h)\s*)?"
        r"(?:(\d+)\s*(?:phút|minutes?|m|p)?\s*)?$",
        re.IGNORECASE,
    )
    values = set()
    for raw_line in text.splitlines():
        line = raw_line.strip()
        match = pattern.fullmatch(line)
        if match is None or not re.search(r"giờ|hour|h|phút|minute|m|p", line, re.I):
            continue
        days, hours, minutes = (int(value or 0) for value in match.groups())
        duration = days * 1440 + hours * 60 + minutes
        if duration > 0:
            values.add(duration)
    return next(iter(values)) if len(values) == 1 else None


def clock_minutes(value):
    if not isinstance(value, str) or not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", value):
        return None
    hours, minutes = map(int, value.split(":"))
    return hours * 60 + minutes


def normalize_duration(row):
    duration = card_duration(row.get("source_card_text"))
    if duration is not None:
        return duration, "explicit_card_duration"
    departure = clock_minutes(row.get("departure_time"))
    arrival = clock_minutes(row.get("arrival_time"))
    if departure is None or arrival is None or departure == arrival:
        return None, "unverified_duration"
    elapsed = (arrival - departure) % 1440
    if row.get("transport_type") == "flight":
        return elapsed, "flight_clock_difference"
    reported = row.get("duration_min")
    if type(reported) is int and reported > 0 and reported % 1440 == elapsed:
        return reported, "source_duration_matches_clocks"
    return None, "unverified_duration"


def clean_records(records):
    rows, issues = [], []
    for index, record in enumerate(records):
        row = {}
        for name, value in record.items():
            key = name.strip()
            if key in row:
                raise ValueError(f"colliding keys after trimming in row {index}")
            row[key] = value.strip() if isinstance(value, str) else value
        if isinstance(row.get("source_url"), str):
            row["source_url"] = "".join(row["source_url"].split())
        reasons = []
        if any(key in row for key in ("source_card_text", "departure_time", "arrival_time")):
            row["duration_min"], _ = normalize_duration(row)
            if row["duration_min"] is None:
                reasons.append("duration_requires_source_verification")
        price = row.get("price_vnd")
        if type(price) in (int, float) and 0 < price < 10000:
            reasons.append("low_price_requires_source_verification")
        if row.get("route_validation_status") == "unverified_requested_route":
            reasons.append("route_requires_source_verification")
        if reasons:
            issues.append({"source_row_index": index, "reasons": reasons})
        rows.append(row)
    return rows, {"issue_row_count": len(issues), "issues": issues}


def extract_bus_stops(row):
    if row.get("transport_type") != "bus":
        return None, None
    stops = [
        line.strip().removeprefix("•").strip()
        for line in str(row.get("source_card_text") or "").splitlines()
        if line.strip().startswith("•")
    ]
    return tuple(stops) if len(stops) == 2 and all(stops) else (None, None)


def record_sha256(row):
    return hashlib.sha256(
        json.dumps(row, ensure_ascii=False, sort_keys=True, allow_nan=False).encode("utf-8")
    ).hexdigest()


def normalize(text):
    text = unicodedata.normalize("NFD", text.casefold().replace("đ", "d"))
    return " ".join("".join(c for c in text if not unicodedata.combining(c)).split())


def known_hcm_origin(pickup):
    origin = normalize(pickup)
    return bool(
        re.search(
            r"\b(?:sai gon|ho chi minh|tp\.hcm|ben xe mien tay|ben xe mien dong"
            r"|ben xe an suong|nga 4 an suong|nga tu an suong|san bay tan son nhat)\b",
            origin,
        )
    )

def exact_destination(dropoff, requested_destination):
    destination = re.sub(
        r"^(?:van phong|vp|ben xe|tram|trung tam|noi thanh)\s+", "", normalize(dropoff)
    )
    return destination == normalize(requested_destination)


def screen_bus_stops(pickup, dropoff, requested_destination):
    """Legacy v3 behavior, retained for reproducibility."""
    return known_hcm_origin(pickup) and exact_destination(dropoff, requested_destination)


def load_stop_crosswalk(path):
    """Load exact, optionally carrier-scoped matches with required source evidence."""
    raw = path.read_bytes()
    source_raw = path.with_suffix(".sources.json").read_bytes()
    sources = json.loads(source_raw.decode("utf-8-sig"))
    if (sources.get("schema_version") != "vexere-stop-evidence-v1"
            or sources.get("geography_version") != "vn63-2024-12-31"):
        raise ValueError("Unexpected stop evidence registry version")
    registry = {}
    for source in sources["sources"]:
        key = source["source_id"]
        parsed = urlparse(source["url"])
        if key in registry or parsed.scheme != "https" or not parsed.netloc or not source.get("evidence_note"):
            raise ValueError("Duplicate/invalid evidence source")
        registry[key] = source
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    required = {"mapping_id", "transport_type", "operator_name", "stop_raw", "locality_label",
                "province_label", "geography_version", "source_id"}
    if not required.issubset(reader.fieldnames or []):
        raise ValueError("Missing stop crosswalk columns")
    index, ids = {}, set()
    for original in reader:
        row = {key: (value or "").strip() for key, value in original.items()}
        if any(not row[key] for key in required - {"locality_label"}):
            raise ValueError("Missing stop crosswalk value")
        if row["transport_type"] not in {"bus", "flight", "train"}:
            raise ValueError("Unsupported crosswalk transport type")
        if row["source_id"] not in registry or row["geography_version"] != "vn63-2024-12-31":
            raise ValueError("Unknown source or geography version")
        key = (row["transport_type"], normalize(row["operator_name"]), normalize(row["stop_raw"]))
        if key in index or row["mapping_id"] in ids:
            raise ValueError("Duplicate/conflicting crosswalk mapping")
        ids.add(row["mapping_id"])
        index[key] = row
    return {"index": index, "sources": registry,
            "sha256": hashlib.sha256(raw + b"\n" + source_raw).hexdigest()}


def lookup_stop(crosswalk, mode, operator, stop):
    if not isinstance(stop, str) or not stop.strip():
        return None
    index = crosswalk["index"]
    return (index.get((mode, normalize(operator or ""), normalize(stop)))
            or index.get((mode, "*", normalize(stop))))


def screen_crosswalk_bus(row, pickup, dropoff, crosswalk):
    """Verify direction and each known endpoint; never use substring geography."""
    origin = lookup_stop(crosswalk, "bus", row.get("operator_name"), pickup)
    destination = lookup_stop(crosswalk, "bus", row.get("operator_name"), dropoff)
    evidence = [item for item in (origin, destination) if item is not None]

    def matches(item, requested):
        labels = {normalize(item["province_label"])}
        if item["locality_label"]:
            labels.add(normalize(item["locality_label"]))
        return normalize(requested or "") in labels

    if origin is not None and not matches(origin, row.get("origin")):
        return False, "mapped_pickup_outside_requested_origin", evidence
    if destination is not None and not matches(destination, row.get("destination")):
        return False, "mapped_dropoff_outside_requested_destination", evidence
    origin_ok = origin is not None or (
        normalize(row.get("origin") or "") == normalize("Hồ Chí Minh") and known_hcm_origin(pickup)
    )
    destination_ok = destination is not None or exact_destination(dropoff, row.get("destination") or "")
    if not origin_ok:
        return False, "pickup_requires_evidence", evidence
    if not destination_ok:
        return False, "dropoff_requires_evidence", evidence
    return True, "ordered_crosswalk_and_exact_source_text", evidence


def extract_nonbus_stops(row):
    lines = [
        line.strip() for line in str(row.get("source_card_text") or "").splitlines()
    ]
    prefix = "san bay " if row.get("transport_type") == "flight" else "ga "
    stops = [line for line in lines if normalize(line).startswith(prefix)]
    return tuple(stops) if len(stops) == 2 else (None, None)


def screen_nonbus(row):
    pickup, dropoff = extract_nonbus_stops(row)
    if not pickup or not dropoff:
        return False
    if row.get("transport_type") == "train":
        return normalize(pickup) == "ga sai gon" and normalize(
            dropoff
        ) == "ga " + normalize(row.get("destination", ""))
    if row.get("transport_type") == "flight":
        # Only exact source airport/place wording; no inferred airport catchment.
        return normalize(pickup) == "san bay tan son nhat" and normalize(
            dropoff
        ) == "san bay " + normalize(row.get("destination", ""))
    return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--stop-crosswalk", type=Path,
                        help="Exact stop crosswalk with adjacent .sources.json evidence registry")
    parser.add_argument("--report", type=Path, help="Optional screening comparison report")
    parser.add_argument("--offer-manifest-key", help="Bronze manifest of the source trip export")
    args = parser.parse_args()
    if args.offer_manifest_key and not re.fullmatch(
        r"bronze/_manifests/vexere/b_vexere_[0-9a-f]{64}\.json", args.offer_manifest_key
    ):
        parser.error("Invalid Vexere offer manifest key")
    outputs = [args.output] + ([args.report] if args.report else [])
    inputs = [args.input] + ([args.stop_crosswalk, args.stop_crosswalk.with_suffix(".sources.json")]
                             if args.stop_crosswalk else [])
    if len({p.resolve() for p in inputs + outputs}) != len(inputs + outputs):
        raise ValueError("Input and output/report paths must be distinct")
    if any(p.exists() for p in outputs):
        raise FileExistsError("Output/report exists; choose new paths to preserve earlier decisions")
    crosswalk = load_stop_crosswalk(args.stop_crosswalk) if args.stop_crosswalk else None
    rows, _ = clean_records(
        json.loads(args.input.read_text(encoding="utf-8-sig"))
    )
    decisions = []
    old_accepted = set()
    for index, row in enumerate(rows):
        pickup, dropoff = extract_bus_stops(row)
        status = "unresolved"
        evidence = []
        screening_note = "missing_ordered_source_stops"
        basis = "Missing explicit stop identity; airport/station parsing not approved"
        if pickup and dropoff:
            if screen_bus_stops(pickup, dropoff, str(row.get("destination") or "")):
                old_accepted.add(index)
                status = "accepted"
                basis = (
                    "Recognized Sai Gon/HCM terminal and exact destination "
                    "after stop prefix removal; automated text screening only"
                )
            if crosswalk:
                accepted, screening_note, evidence = screen_crosswalk_bus(row, pickup, dropoff, crosswalk)
                status = "accepted" if accepted else "unresolved"
                basis = (
                    "Automated ordered stop comparison; exact curated historical stop crosswalk "
                    "where available, otherwise legacy source-text identity. Not manual trip verification. "
                    f"Result: {screening_note}"
                )
        elif row.get("transport_type") in {"flight", "train"}:
            pickup, dropoff = extract_nonbus_stops(row)
            if screen_nonbus(row):
                old_accepted.add(index)
                status = "accepted"
                basis = (
                    "Ordered source airport/station names "
                    "match exact requested place wording"
                )
            else:
                basis = (
                    "Stop text needs geographic review; "
                    "no substring geography inference"
                )
        decision = {
                "source_row_index": index,
            "record_sha256": record_sha256(row),
                "status": status,
                "basis": basis,
                "review_method": "automated_ordered_stops_exact_destination_v3",
                "pickup_raw": pickup,
                "dropoff_raw": dropoff,
            }
        if args.offer_manifest_key:
            decision["source_offer_manifest_key"] = args.offer_manifest_key
        if crosswalk:
            decision.update({
                "crosswalk_sha256": crosswalk["sha256"],
                "crosswalk_geography_version": "vn63-2024-12-31",
                "crosswalk_mapping_ids": [item["mapping_id"] for item in evidence],
                "crosswalk_evidence": [{"mapping_id": item["mapping_id"], "source_id": item["source_id"],
                                        "source_url": crosswalk["sources"][item["source_id"]]["url"]}
                                       for item in evidence],
            })
            if row.get("transport_type") == "bus":
                decision["review_method"] = "automated_ordered_stop_crosswalk_v4"
                decision["screening_note"] = screening_note
        decisions.append(decision)
    accepted_indices = {d["source_row_index"] for d in decisions if d["status"] == "accepted"}
    summary = {"row_count": len(rows), "status_counts": dict(Counter(d["status"] for d in decisions)),
               "previous_accepted_rows": len(old_accepted),
               "newly_accepted_rows": len(accepted_indices - old_accepted),
               "previously_accepted_now_unresolved": len(old_accepted - accepted_indices),
               "crosswalk_sha256": crosswalk["sha256"] if crosswalk else None,
               "gold_or_api_changed": False,
               "note": "Candidate source-stop screening only; Gold still requires quality checks."}
    by_destination = []
    for destination in sorted({str(row.get("destination") or "") for row in rows}):
        indices = {i for i, row in enumerate(rows) if str(row.get("destination") or "") == destination}
        accepted = indices & accepted_indices
        by_destination.append({
            "destination": destination, "raw_rows": len(indices),
            "raw_operators": len({rows[i].get("operator_name") for i in indices}),
            "previous_accepted_rows": len(indices & old_accepted), "accepted_rows": len(accepted),
            "accepted_operators": sorted({str(rows[i].get("operator_name") or "") for i in accepted}),
            "unresolved_rows": len(indices - accepted),
        })
    summary["destinations"] = by_destination
    # Serialize before either write, preserving source order and earlier decision files.
    decisions_text = json.dumps(decisions, ensure_ascii=False, indent=2, allow_nan=False)
    report_text = json.dumps(summary, ensure_ascii=False, indent=2, allow_nan=False)
    with args.output.open("x", encoding="utf-8") as handle:
        handle.write(decisions_text + "\n")
    if args.report:
        with args.report.open("x", encoding="utf-8") as handle:
            handle.write(report_text + "\n")
    print(json.dumps({key: value for key, value in summary.items() if key != "destinations"}, ensure_ascii=True))


if __name__ == "__main__":
    main()
