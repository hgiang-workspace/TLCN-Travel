"""Conservative source-text screening, not canonical geographic verification."""

import argparse
import hashlib
import importlib.util
import json
import re
import unicodedata
from collections import Counter
from pathlib import Path


def normalize(text):
    text = unicodedata.normalize("NFD", text.casefold().replace("đ", "d"))
    return " ".join("".join(c for c in text if not unicodedata.combining(c)).split())


def screen_bus_stops(pickup, dropoff, requested_destination):
    """Source stop aliases only; do not assign a canonical province or geo ID."""
    origin = normalize(pickup)
    destination = normalize(dropoff)
    known_origin = bool(
        re.search(
            r"\b(?:sai gon|ho chi minh|tp\.hcm|ben xe mien tay|ben xe mien dong"
            r"|ben xe an suong|nga 4 an suong|nga tu an suong|san bay tan son nhat)\b",
            origin,
        )
    )
    destination = re.sub(
        r"^(?:van phong|vp|ben xe|tram|trung tam|noi thanh)\s+", "", destination
    )
    return known_origin and destination == normalize(requested_destination)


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
    args = parser.parse_args()
    if args.input.resolve() == args.output.resolve():
        raise ValueError("Output must differ from input")
    root = Path(__file__).resolve().parents[2]
    spec = importlib.util.spec_from_file_location(
        "cleaner", root / "ingestion/transport/data/raw/transport/clean_vexere.py"
    )

    cleaner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cleaner)
    rows, _ = cleaner.clean_records(
        json.loads(args.input.read_text(encoding="utf-8-sig"))
    )
    decisions = []
    for index, row in enumerate(rows):
        pickup, dropoff = cleaner.extract_bus_stops(row)
        status = "unresolved"
        basis = "Missing explicit stop identity; airport/station parsing not approved"
        if pickup and dropoff:
            if screen_bus_stops(pickup, dropoff, str(row.get("destination") or "")):
                status = "accepted"
                basis = (
                    "Recognized Sai Gon/HCM terminal and exact destination "
                    "after stop prefix removal; automated text screening only"
                )
        elif row.get("transport_type") in {"flight", "train"}:
            pickup, dropoff = extract_nonbus_stops(row)
            if screen_nonbus(row):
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
        decisions.append(
            {
                "source_row_index": index,
                "record_sha256": hashlib.sha256(
                    json.dumps(
                        row, ensure_ascii=False, sort_keys=True, allow_nan=False
                    ).encode("utf-8")
                ).hexdigest(),
                "status": status,
                "basis": basis,
                "review_method": "automated_ordered_stops_exact_destination_v3",
                "pickup_raw": pickup,
                "dropoff_raw": dropoff,
            }
        )
    with args.output.open("x", encoding="utf-8") as handle:
        json.dump(decisions, handle, ensure_ascii=False, indent=2, allow_nan=False)
    print(json.dumps(dict(Counter(d["status"] for d in decisions))))


if __name__ == "__main__":
    main()
