"""Load tourism events using the checked-in geography mapping."""

import csv
import json
from datetime import date, datetime, timezone
from pathlib import Path

from scripts.silver.commit_weather import ROOT, load_silver
from travel_intelligence.ingestion.adapters import payload_hash
from travel_intelligence.silver.province import PROVINCE_RULE_PATH, load_travel_geography_taxonomy
from travel_intelligence.silver.weather import digest

MAPPING = ROOT / "configs/geography/event_trends_mapping.csv"
RECORD_TYPES = ("event", "event_csv_v1")


def load_mapping():
    taxonomy = load_travel_geography_taxonomy(ROOT / PROVINCE_RULE_PATH)
    geography_ids = {row.geo_id for row in taxonomy.geographies}
    mapping = {}
    with MAPPING.open(encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            label = row["source_label"].strip()
            geo_id = row["geo_id"].strip() or None
            if not label or label in mapping or (geo_id and geo_id not in geography_ids):
                raise ValueError(f"Invalid tourism event geography mapping: {label!r}")
            mapping[label] = geo_id
    return mapping


def map_rows(records, build_id):
    mapping = load_mapping()
    rows = []
    for record in records:
        record_type = record["record_type"]
        if record_type not in RECORD_TYPES:
            raise ValueError("Unexpected tourism event record type")
        payload = json.loads(record["payload_json"])
        if payload_hash(payload) != record["payload_hash"]:
            raise ValueError("Tourism event payload hash differs from Bronze")
        raw = payload if record_type == "event" else payload["source_csv_row"]
        event_id = raw["event_id"].strip()
        name = raw["event_name"].strip()
        province = raw["province"].strip()
        start = date.fromisoformat(raw["start_date"])
        end = date.fromisoformat(raw["end_date"])
        collected = datetime.fromisoformat(raw["crawl_time"])
        if not (event_id and name and province) or start > end or collected.utcoffset() is None:
            raise ValueError(f"Invalid tourism event identity or dates: {event_id!r}")
        rows.append({
            "event_sk": digest(["tourism_events", event_id]),
            "silver_build_id": build_id,
            "bronze_manifest_key": record["manifest_key"],
            "source_row_index": record["source_row_index"],
            "source_payload_hash": record["payload_hash"],
            "source_event_id": event_id,
            "event_name": name,
            "event_type_raw": raw.get("event_type") or None,
            "description": raw.get("description") or None,
            "province_raw": raw["province"],
            "location_raw": raw.get("location") or None,
            "geo_id": mapping.get(province),
            "start_date": start,
            "end_date": end,
            "date_precision": "unverified",
            "source": raw["source"],
            "source_url": raw["source_url"],
            "collected_at_utc": collected.astimezone(timezone.utc).replace(tzinfo=None),
        })
    return rows


if __name__ == "__main__":
    load_silver(
        "tourism_event", "tourism_events", RECORD_TYPES, map_rows,
        version="tourism-event-silver-v1",
        source_files=[Path(__file__).resolve(), MAPPING, ROOT / PROVINCE_RULE_PATH],
    )
