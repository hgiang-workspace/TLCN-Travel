"""PLAN or explicitly publish source-aligned Events CSV to Bronze."""

import argparse
import csv
import hashlib
import json
import os
from dataclasses import asdict
from datetime import date, datetime, timezone
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

from travel_intelligence.ingestion.bronze_writer import (
    MinioObjectStore,
    publish_bronze,
)
from travel_intelligence.ingestion.tripadvisor import (
    BronzeRow,
    batch_id_for,
    canonical_json,
    payload_hash,
)

VERSION = "tourism-events-csv-v1"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("ingestion/event/data/raw/tourism_events.csv"),
    )
    parser.add_argument("--expected-batch-id")
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument(
        "--endpoint",
        default=os.environ.get("MINIO_ENDPOINT", "127.0.0.1:9000"),
    )
    args = parser.parse_args()

    raw = args.input.read_bytes()
    reader = csv.DictReader(StringIO(raw.decode("utf-8-sig")))

    required = {
        "event_id", "event_name", "province",
        "start_date", "end_date",
        "source", "source_url", "crawl_time",
    }
    fields = reader.fieldnames or []
    if not required.issubset(fields) or len(fields) != len(set(fields)):
        raise ValueError("Missing or duplicate CSV columns")

    records = list(reader)
    if not records:
        raise ValueError("Events CSV is empty")

    batch_id = batch_id_for(raw, "tourism_events", VERSION)

    if args.execute_writes and args.expected_batch_id != batch_id:
        raise ValueError("Batch ID differs from PLAN; refusing write")

    rows = []
    seen_ids = set()
    starts, ends = [], []
    ingested = datetime.now(timezone.utc).isoformat()

    for index, record in enumerate(records):
        if None in record or any(value is None for value in record.values()):
            raise ValueError(f"Malformed CSV row: {index + 2}")

        if any(not record[field].strip() for field in required):
            raise ValueError(f"Missing required value: row {index + 2}")

        event_id = record["event_id"]
        if event_id in seen_ids:
            raise ValueError(f"Duplicate event ID: {event_id}")
        seen_ids.add(event_id)

        start = date.fromisoformat(record["start_date"])
        end = date.fromisoformat(record["end_date"])
        if end < start:
            raise ValueError(f"Invalid event date range: {event_id}")

        collected = datetime.fromisoformat(
            record["crawl_time"].replace("Z", "+00:00")
        )
        if collected.utcoffset() is None:
            raise ValueError("crawl_time must include timezone")

        url = urlsplit(record["source_url"])
        if url.scheme not in ("http", "https") or not url.hostname:
            raise ValueError(f"Invalid source URL: {event_id}")

        payload = {
            "adapter_version": VERSION,
            "source_csv_row": record,
            "date_precision": "unverified",
            "event_status": "source_reported_not_independently_verified",
        }

        rows.append(BronzeRow(
            source_row_index=index,
            source_id="tourism_events",
            record_type="event_csv_v1",
            source_record_id=event_id,
            source_uri=record["source_url"],
            batch_id=batch_id,
            ingested_at=ingested,
            source_collected_at_raw=record["crawl_time"],
            source_file=args.input.as_posix(),
            payload_hash=payload_hash(payload),
            payload_json=canonical_json(payload),
        ))
        starts.append(start)
        ends.append(end)

    result = SimpleNamespace(
        source_id="tourism_events",
        record_type="event_csv_v1",
        nested_field=None,
        batch_id=batch_id,
        input_sha256=hashlib.sha256(raw).hexdigest(),
        rows=tuple(rows),
        accepted_records=len(rows),
        rejected_records=0,
        nested_review_count=0,
    )

    report = {
        "mode": "WRITE" if args.execute_writes else "PLAN",
        "batch_id": batch_id,
        "input_sha256": result.input_sha256,
        "row_count": len(rows),
        "unique_event_ids": len(seen_ids),
        "source_location_labels": len({
            record["province"] for record in records
        }),
        "first_start_date": min(starts).isoformat(),
        "last_end_date": max(ends).isoformat(),
        "geography_mapping_applied": False,
        "date_precision_verified": False,
    }

    if args.execute_writes:
        from minio import Minio

        endpoint = args.endpoint
        secure = endpoint.startswith("https://")
        endpoint = (
            endpoint.removeprefix("https://")
            .removeprefix("http://")
            .rstrip("/")
        )
        client = Minio(
            endpoint,
            access_key=os.environ["MINIO_ROOT_USER"],
            secret_key=os.environ["MINIO_ROOT_PASSWORD"],
            secure=secure,
        )
        publication = asdict(publish_bronze(
            MinioObjectStore(
                client,
                os.environ.get("S3_BUCKET", "travel-lakehouse"),
            ),
            result,
        ))
        publication.pop("payload_hashes", None)
        report["publication"] = publication

    print(json.dumps(report, ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()