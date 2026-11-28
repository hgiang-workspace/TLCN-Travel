"""Publish validated Google Trends CSVs to Bronze with explicit write control."""

import argparse
import json
import os
from dataclasses import asdict
from pathlib import Path

from travel_intelligence.ingestion.bronze_writer import (
    MinioObjectStore,
    publish_bronze,
)
from travel_intelligence.ingestion.google_trends import (
    adapt_google_trends_verified,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=Path("ingestion/google_trend/raw"),
    )
    parser.add_argument("--expected-batch-id")
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument(
        "--endpoint",
        default=os.environ.get("MINIO_ENDPOINT", "127.0.0.1:9000"),
    )
    parser.add_argument(
        "--bucket",
        default=os.environ.get("S3_BUCKET", "travel-lakehouse"),
    )
    args = parser.parse_args()

    result = adapt_google_trends_verified(args.input_dir)

    if args.execute_writes and args.expected_batch_id != result.batch_id:
        raise ValueError("Batch ID differs from validated PLAN; refusing write")

    report = {
        "mode": "WRITE" if args.execute_writes else "PLAN",
        "batch_id": result.batch_id,
        "input_sha256": result.input_sha256,
        "file_count": len(result.files),
        "row_count": result.accepted_records,
        "request_context_verified": True,
        "ready_for_dashboard": False,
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
        publication = asdict(
            publish_bronze(
                MinioObjectStore(client, args.bucket),
                result,
            )
        )
        publication.pop("payload_hashes", None)
        report["publication"] = publication

    print(json.dumps(report, ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()