"""Minimal tourism event rows from the enriched source payload."""

import json
from datetime import date
from urllib.parse import urlsplit

from travel_intelligence.silver.places import geography, text


def normalize_events(records, provinces, destinations):
    rows, seen = [], set()
    for record in records:
        if record["source_id"] != "tourism_events" or record["record_type"] != "event":
            raise ValueError("Expected tourism_events/event Bronze")
        payload = json.loads(record["payload_json"])
        values = {
            key: text(payload.get(key))
            for key in (
                "event_id",
                "event_name",
                "event_type",
                "location",
                "description",
                "source",
                "source_url",
            )
        }
        if any(
            not values[k] for k in ("event_id", "event_name", "source", "source_url")
        ):
            raise ValueError("Event identity/name/source URL is required")
        if record["source_record_id"] != values["event_id"]:
            raise ValueError("Event ID differs from its Bronze envelope")
        identity = values["source"], values["event_id"]
        if identity in seen:
            raise ValueError("Duplicate source/event_id in Bronze snapshot")
        seen.add(identity)
        parsed = urlsplit(values["source_url"])
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("Invalid event source_url")
        start, end = (
            date.fromisoformat(payload["start_date"]),
            date.fromisoformat(payload["end_date"]),
        )
        if start > end:
            raise ValueError("Event start_date exceeds end_date")
        province, destination = geography(payload, provinces, destinations)
        rows.append(
            {
                **values,
                "province_id": province,
                "destination_id": destination,
                "start_date": start,
                "end_date": end,
            }
        )
    if not rows:
        raise ValueError("Event Bronze snapshot is empty")
    return rows, {
        "input_rows": len(rows),
        "missing_province": sum(r["province_id"] is None for r in rows),
        "missing_destination": sum(r["destination_id"] is None for r in rows),
    }
