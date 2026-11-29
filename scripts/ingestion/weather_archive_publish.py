"""PLAN or explicitly publish one complete native weather capture to Bronze."""

import argparse
import json
import os
from dataclasses import asdict
from pathlib import Path

from travel_intelligence.ingestion.weather_archive import adapt_archive


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-directory", type=Path, required=True)
    parser.add_argument("--expected-batch-id")
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument(
        "--endpoint", default=os.environ.get("MINIO_ENDPOINT", "127.0.0.1:9000"),
    )
    parser.add_argument(
        "--bucket", default=os.environ.get("S3_BUCKET", "travel-lakehouse"),
    )
    args = parser.parse_args()
    batch = adapt_archive(args.run_directory)
    if args.execute_writes and args.expected_batch_id != batch.batch_id:
        raise ValueError("Batch ID differs from PLAN; refusing write")
    keys = {row.source_record_id for row in batch.rows}
    if len(keys) != batch.accepted_records:
        raise ValueError("Duplicate native weather record keys")
    report = {
        "mode": "WRITE" if args.execute_writes else "PLAN",
        "writes_authorized": args.execute_writes,
        "batch_id": batch.batch_id, "input_sha256": batch.input_sha256,
        "source_id": batch.source_id, "record_type": batch.record_type,
        "file_count": len(batch.files), "row_count": batch.accepted_records,
        "unique_record_keys": len(keys), **batch.inventory,
        "ready_for_dashboard": False,
        "note": (
            "Native daily values and both requested/returned grid coordinates "
            "preserved. Source points are not province area averages. "
            "This is a new API batch, not verification of the old CSVs."
        ),
        "input_files": batch.files,
    }
    if args.execute_writes:
        from minio import Minio

        from travel_intelligence.ingestion.bronze_writer import (
            MinioObjectStore,
            publish_bronze,
        )

        endpoint = args.endpoint
        secure = endpoint.startswith("https://")
        endpoint = endpoint.removeprefix("https://").removeprefix("http://")
        client = Minio(
            endpoint.rstrip("/"), access_key=os.environ["MINIO_ROOT_USER"],
            secret_key=os.environ["MINIO_ROOT_PASSWORD"], secure=secure,
        )
        publication = asdict(publish_bronze(
            MinioObjectStore(client, args.bucket), batch,
        ))
        publication.pop("payload_hashes", None)
        report["publication"] = publication
    print(json.dumps(report, ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()
