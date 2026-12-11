"""Fetch and publish changed weather forecasts in one run."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, date, datetime
from typing import Any
from uuid import uuid4

from travel_intelligence.ingestion.openmeteo_forecast import (
    DAILY_FIELDS,
    HOURLY_FIELDS,
    VIETNAM,
    fetch_forecasts,
    read_cities,
    run_weather_sql,
)

READ_STATE = """
SELECT coalesce(jsonb_object_agg(record_key, last_payload), '{}'::jsonb)
FROM weather_streaming.producer_state
WHERE record_key IN (SELECT jsonb_array_elements_text(:'keys'::jsonb));
"""

SAVE_RESULT = """
WITH saved AS (
    INSERT INTO weather_streaming.producer_state
        (record_key, city_id, dataset_type, last_payload, published_at)
    SELECT record_key, :'city_id', dataset_type, last_payload, published_at
    FROM jsonb_to_recordset(:'acknowledged'::jsonb) AS records(
        record_key text, dataset_type text, last_payload jsonb, published_at timestamptz
    )
    ON CONFLICT (record_key) DO UPDATE
    SET last_payload = EXCLUDED.last_payload, published_at = EXCLUDED.published_at
    RETURNING published_at
)
UPDATE weather_streaming.ingestion_status
SET last_checked_at = :'checked_at'::timestamptz,
    last_success_at = coalesce(nullif(:'success_at', '')::timestamptz, last_success_at),
    last_published_at = coalesce(
        (SELECT max(published_at) FROM saved), last_published_at
    ),
    status = :'status',
    error_message = nullif(:'error', '')
WHERE city_id = :'city_id';
"""


def forecast_events(forecasts: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    events = []
    for dataset_type, period, fields in (
        ("hourly", "forecast_time", HOURLY_FIELDS),
        ("daily", "forecast_date", DAILY_FIELDS),
    ):
        for row in forecasts[dataset_type]:
            key = f"{row['city_id']}|{row[period]}"
            events.append(
                {
                    "dataset_type": dataset_type,
                    "key": key,
                    "record_key": f"{dataset_type}|{key}",
                    "metrics": {field: row[field] for field in fields},
                    "row": row,
                }
            )
    return events


def publish_changed(
    producer: Any, events: list[dict[str, Any]], state: dict[str, Any]
) -> tuple[list[dict[str, Any]], str | None]:
    acknowledged = []
    for event in events:
        if state.get(event["record_key"]) == event["metrics"]:
            continue

        topic = f"weather.raw.{event['dataset_type']}"
        try:
            message = json.dumps(
                {
                    **event["row"],
                    "event_type": "weather_forecast",
                    "schema_version": 1,
                    "event_id": str(uuid4()),
                },
                allow_nan=False,
            ).encode("utf-8")
            producer.send(topic, key=event["key"].encode("utf-8"), value=message).get(
                timeout=15
            )
        except Exception as error:
            return acknowledged, f"Kafka {topic}: {error}"

        acknowledged.append(
            {
                "record_key": event["record_key"],
                "dataset_type": event["dataset_type"],
                "last_payload": event["metrics"],
                "published_at": datetime.now(UTC).isoformat(),
            }
        )
    return acknowledged, None


def run_city(producer: Any, city: dict[str, Any], day: date) -> dict[str, Any]:
    city_id = city["city_id"]
    checked_at = datetime.now(UTC).isoformat()
    success_at = ""
    acknowledged = []
    error = None
    try:
        forecasts = fetch_forecasts([city], day)
        success_at = datetime.now(UTC).isoformat()
        events = forecast_events(forecasts)
        keys = json.dumps([event["record_key"] for event in events])
        state = json.loads(run_weather_sql(READ_STATE, keys=keys))
        acknowledged, error = publish_changed(producer, events, state)
    except (RuntimeError, ValueError) as failure:
        error = str(failure) or type(failure).__name__

    status = "error" if error else "published" if acknowledged else "unchanged"
    run_weather_sql(
        SAVE_RESULT,
        acknowledged=json.dumps(acknowledged, allow_nan=False),
        city_id=city_id,
        checked_at=checked_at,
        success_at=success_at,
        status=status,
        error=error or "",
    )
    return {
        "city_id": city_id,
        "status": status,
        "published": len(acknowledged),
        "error": error,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--city-id", help="Publish forecasts for one city")
    parser.add_argument("--bootstrap-server", default="127.0.0.1:29092")
    args = parser.parse_args()

    try:
        from kafka import KafkaProducer
        from kafka.errors import KafkaError
    except ModuleNotFoundError as error:
        print(f"Kafka producer dependency unavailable: {error}", file=sys.stderr)
        return 1

    failed = False
    try:
        day = datetime.now(VIETNAM).date()
        cities = read_cities(args.city_id)
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap_server,
            acks="all",
            allow_auto_create_topics=False,
            api_version_auto_timeout_ms=5_000,
            max_block_ms=10_000,
        )
        try:
            for city in cities:
                try:
                    result = run_city(producer, city, day)
                except RuntimeError as error:
                    print(f"{city['city_id']}: {error}", file=sys.stderr)
                    failed = True
                    continue
                print(json.dumps(result, ensure_ascii=False), flush=True)
                failed |= result["status"] == "error"
        finally:
            producer.close(timeout=5)
    except (KafkaError, RuntimeError, ValueError, ModuleNotFoundError) as error:
        print(f"Weather producer failed: {error}", file=sys.stderr)
        return 1
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
