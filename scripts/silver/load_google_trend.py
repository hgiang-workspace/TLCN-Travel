"""Load verified daily Google Trends observations from Bronze."""

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from scripts.silver.commit_weather import load_silver
from travel_intelligence.ingestion import google_trends
from travel_intelligence.ingestion.adapters import payload_hash
from travel_intelligence.silver.weather import digest

RECORD_TYPE = "interest_over_time"
NORMALIZATION_SCOPE = "single_keyword_full_requested_window"


def parse_observation(record):
    if record["record_type"] != RECORD_TYPE:
        raise ValueError("Expected Google Trends interest_over_time records")
    payload = json.loads(record["payload_json"])
    if (
        payload_hash(payload) != record["payload_hash"]
        or payload["normalization_scope"] != NORMALIZATION_SCOPE
    ):
        raise ValueError("Google Trends payload hash or normalization differs from Bronze")
    query = {name: payload[name] for name in google_trends.QUERY_FIELDS}
    start = date.fromisoformat(query["start"])
    end = date.fromisoformat(query["end"])
    point = payload["timeline_point"]
    timestamp = point["time"]
    if not (type(timestamp) is int or isinstance(timestamp, str) and timestamp.isascii()
            and timestamp.isdecimal()):
        raise ValueError("Invalid Google Trends point timestamp")
    day = datetime.fromtimestamp(int(timestamp), timezone.utc).date()
    collected = datetime.fromisoformat(record["source_collected_at_raw"])
    if collected.utcoffset() is None or not start <= day <= end:
        raise ValueError("Google Trends date or collection timestamp is invalid")
    collected_utc = collected.astimezone(timezone.utc)
    if day > collected_utc.date():
        raise ValueError("Google Trends point was observed after collection")
    values = point["value"]
    if (
        not isinstance(values, list) or len(values) != 1
        or type(values[0]) is not int or not 0 <= values[0] <= 100
    ):
        raise ValueError("Expected one Google Trends score in 0–100")
    partial = point.get("isPartial")
    if partial is not None and type(partial) is not bool:
        raise ValueError("Google Trends partial flag must be boolean")
    return {
        "bronze_manifest_key": record["manifest_key"],
        "source_row_index": record["source_row_index"],
        "source_payload_hash": record["payload_hash"],
        "geo_id": query["geo_id"],
        "geo_name": query["geo_name"],
        "keyword": query["keyword"],
        "search_geo": query["search_geo"],
        "category": query["category"],
        "search_property": query["property"],
        "timezone_minutes": query["timezone_minutes"],
        "observation_date": day,
        "interest_score": values[0],
        "collected_at_utc": collected_utc.replace(tzinfo=None),
        "request_start": start,
        "request_end": end,
        "normalization_group": payload_hash(query),
        "normalization_scope": NORMALIZATION_SCOPE,
        "source_is_partial": partial,
    }


def select_batches(reader, pins, *, explicit, grain):
    batches = {}
    for pin in pins:
        rows = [parse_observation(record) for record in reader.records((pin,))]
        groups = {row["normalization_group"] for row in rows}
        collection_times = {row["collected_at_utc"] for row in rows}
        days = sorted(row["observation_date"] for row in rows)
        if len(groups) != 1 or len(collection_times) != 1 or len(days) != len(set(days)):
            raise ValueError(f"Invalid Google Trends query batch: {pin.manifest_key}")
        matches_grain = (
            all(day.day == 1 for day in days)
            if grain == "monthly"
            else all(end - start == timedelta(days=1) for start, end in zip(days, days[1:]))
        )
        if len(days) < 2 or not matches_grain:
            if explicit:
                raise ValueError(f"Expected {grain} Google Trends input: {pin.manifest_key}")
            continue
        group = groups.pop()
        collected = collection_times.pop()
        previous = batches.get(group)
        if previous is not None and collected == previous[0]:
            raise ValueError(f"Conflicting Google Trends captures at {collected} for {group}")
        if previous is None or collected > previous[0]:
            batches[group] = (collected, pin, rows)

    if not batches:
        raise ValueError(f"Missing {grain} Google Trends Bronze input")
    selected = sorted(batches.values(), key=lambda batch: batch[1].manifest_key)
    return tuple(pin for _, pin, _ in selected), (
        row for _, _, rows in selected for row in rows
    )


def select_daily_batches(reader, pins, *, explicit):
    return select_batches(reader, pins, explicit=explicit, grain="daily")


def map_rows(records, build_id):
    return [
        {
            **row, "silver_build_id": build_id,
            "observation_sk": digest([
                row["normalization_group"], row["observation_date"].isoformat(),
            ]),
        }
        for row in records
    ]


if __name__ == "__main__":
    load_silver(
        "google_trend", "google_trends", (RECORD_TYPE,), map_rows,
        version="google-trend-daily-silver-v1",
        source_files=[Path(__file__).resolve(), Path(google_trends.__file__)],
        select=select_daily_batches, selection="all",
    )
