#!/usr/bin/env python3
"""Publish a validated source JSON snapshot to immutable Bronze objects."""

from __future__ import annotations

import argparse
import json
import os
from datetime import date
from pathlib import Path

from minio import Minio

from travel_intelligence.ingestion.bronze_writer import MinioObjectStore, publish_bronze
from travel_intelligence.ingestion.import_snapshot import ADAPTERS, prepare_import


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", choices=tuple(ADAPTERS))
    parser.add_argument("snapshot", type=Path)
    parser.add_argument(
        "--endpoint", default=os.environ.get("MINIO_ENDPOINT", "127.0.0.1:9000")
    )
    parser.add_argument(
        "--bucket",
        default=os.environ.get(
            "BRONZE_BUCKET", os.environ.get("S3_BUCKET", "travel-lakehouse")
        ),
    )
    parser.add_argument("--secure", action="store_true")
    parser.add_argument(
        "--allow-local-source",
        action="store_true",
        help="allow a snapshot outside tests/fixtures after explicit review",
    )
    parser.add_argument(
        "--ingest-date",
        type=date.fromisoformat,
        help="YYYY-MM-DD; reuse the original date for interrupted batches",
    )
    args = parser.parse_args()
    fixture_root = Path(__file__).resolve().parents[2] / "tests/fixtures"
    if args.snapshot.resolve().parent != fixture_root and not args.allow_local_source:
        parser.error(
            "snapshot must be directly under tests/fixtures unless "
            "--allow-local-source is provided"
        )
    result = prepare_import(args.source, args.snapshot)
    client = Minio(
        args.endpoint,
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=args.secure,
    )
    publication = publish_bronze(
        MinioObjectStore(client, args.bucket), result, ingest_date=args.ingest_date
    )
    print(
        json.dumps(
            {
                "status": publication.status,
                "source": args.source,
                "batch_id": publication.batch_id,
                "row_count": publication.row_count,
                "nested_record_count": publication.nested_review_count,
                "bucket": args.bucket,
                "parquet_key": publication.parquet_key,
                "manifest_key": publication.manifest_key,
            },
            ensure_ascii=False,
            indent=2,
        ),
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
