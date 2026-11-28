"""PLAN or explicitly publish reviewed TikTok with original raw evidence to Bronze."""

from __future__ import annotations

import argparse
import json
import os
from dataclasses import asdict
from pathlib import Path

from travel_intelligence.ingestion.bronze_writer import MinioObjectStore, publish_bronze
from travel_intelligence.ingestion.tiktok_reviewed import adapt_reviewed_tiktok


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--raw-source", type=Path, required=True)
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument(
        "--endpoint", default=os.environ.get("MINIO_ENDPOINT", "127.0.0.1:9000")
    )
    parser.add_argument(
        "--bucket", default=os.environ.get("S3_BUCKET", "travel-lakehouse")
    )
    args = parser.parse_args()
    result = adapt_reviewed_tiktok(args.input, args.raw_source)
    report = {
        "mode": "WRITE" if args.execute_writes else "PLAN",
        "batch_id": result.batch_id,
        "record_type": result.record_type,
        "input_sha256": result.input_sha256,
        "raw_sha256": result.raw_sha256,
        "video_rows": result.accepted_records,
        "raw_observations": result.raw_observation_count,
        "keyword_links": result.association_count,
        "comments": result.nested_review_count,
        "relevance_counts": result.label_counts,
        "tourism_release_authorized": False,
    }
    if args.execute_writes:
        from minio import Minio

        client = Minio(
            args.endpoint,
            access_key=os.environ["MINIO_ROOT_USER"],
            secret_key=os.environ["MINIO_ROOT_PASSWORD"],
            secure=False,
        )
        report["publication"] = asdict(
            publish_bronze(
                MinioObjectStore(client, args.bucket),
                result,
            )
        )
        # Per-row hashes are already in the manifest; keep console output compact.
        report["publication"].pop("payload_hashes", None)
    print(json.dumps(report, ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()
