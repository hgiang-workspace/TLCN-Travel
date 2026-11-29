"""PLAN or explicitly publish unchanged daily weather CSV values to Bronze."""

import argparse
import json
import os
from dataclasses import asdict
from pathlib import Path

from travel_intelligence.ingestion.weather import adapt_weather


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input-dir", type=Path, default=Path("ingestion/weather_data"),
    )
    parser.add_argument("--expected-batch-id")
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument(
        "--endpoint", default=os.environ.get("MINIO_ENDPOINT", "127.0.0.1:9000"),
    )
    parser.add_argument(
        "--bucket", default=os.environ.get("S3_BUCKET", "travel-lakehouse"),
    )
    args = parser.parse_args()
    batch = adapt_weather(args.input_dir)
    if args.execute_writes and args.expected_batch_id != batch.batch_id:
        raise ValueError("Batch ID differs from PLAN; refusing write")
    keys = {(row.batch_id, row.source_row_index) for row in batch.rows}
    if len(keys) != batch.accepted_records:
        raise ValueError("Duplicate weather Bronze record keys")
    report = {
        "mode": "WRITE" if args.execute_writes else "PLAN",
        "writes_authorized": args.execute_writes,
        "batch_id": batch.batch_id, "input_sha256": batch.input_sha256,
        "source_id": batch.source_id, "record_type": batch.record_type,
        "provider_basis": "owner_statement",
        "file_count": len(batch.files), "row_count": batch.accepted_records,
        "unique_record_keys": len(keys),
        "first_date": batch.inventory["first_date"],
        "last_date": batch.inventory["last_date"],
        "complete_file_months": batch.inventory["complete_file_months"],
        "incomplete_file_months": batch.inventory["incomplete_file_months"],
        "data_checks_passed": batch.inventory["data_checks_passed"],
        "request_context_verified": False, "source_units_verified": False,
        "geography_mapping_applied": False, "ready_for_dashboard": False,
        "note": (
            "Source CSV strings retained. Units, timezone, endpoint, model and "
            "collection time remain unknown; Bronze storage does not verify them."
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
