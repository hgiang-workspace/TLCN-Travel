#!/usr/bin/env python3
"""Run snapshot-pinned TripAdvisor enrichment reconciliation without writes."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path

from minio import Minio

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.common.configuration import (
    default_config_paths,
    load_validated,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.sentiment.reuse import (
    TaxonomyArtifact,
    taxonomy_artifact_fingerprint,
)
from travel_intelligence.sentiment.reuse_read import (
    BronzeObjectPin,
    BronzeSnapshotReader,
    IcebergSnapshotPin,
    TrinoSnapshotReader,
    reconcile_reuse,
)


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"required environment variable is missing: {name}")
    return value


def _bytes(store: MinioObjectStore, key: str) -> bytes:
    value = store.get(key)
    if value is None:
        raise RuntimeError(f"explicit Bronze object is missing: {key}")
    return value


def _hash(value: bytes) -> str:
    return "sha256:" + hashlib.sha256(value).hexdigest()


def _bronze_pins(
    store: MinioObjectStore, manifest_keys: list[str]
) -> tuple[BronzeObjectPin, ...]:
    pins = []
    for key in sorted(manifest_keys):
        manifest_bytes = _bytes(store, key)
        manifest = json.loads(manifest_bytes)
        parquet_key = str(manifest.get("parquet_key") or "")
        if not parquet_key:
            raise RuntimeError(f"manifest has no Parquet key: {key}")
        parquet_bytes = _bytes(store, parquet_key)
        pins.append(
            BronzeObjectPin(
                key,
                _hash(manifest_bytes),
                parquet_key,
                _hash(parquet_bytes),
            )
        )
    return tuple(pins)


def _artifact_hashes(paths: list[Path]) -> dict[str, str]:
    return {
        str(path): _hash(path.read_bytes())
        for path in sorted(paths, key=lambda item: str(item))
    }


def main() -> None:
    raise RuntimeError(
        "RETIRED: legacy Silver/Gold execution is disabled; "
        "use native v2 and v2 builders"
    )
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest-key", action="append", required=True)
    parser.add_argument("--review-snapshot", type=int, required=True)
    parser.add_argument("--aspect-snapshot", type=int, required=True)
    parser.add_argument("--run-snapshot", type=int, required=True)
    parser.add_argument("--code-commit", required=True)
    parser.add_argument("--page-size", type=int, default=2_000)
    args = parser.parse_args()

    client = Minio(
        os.getenv("MINIO_ENDPOINT", "127.0.0.1:9000"),
        access_key=_required("MINIO_ROOT_USER"),
        secret_key=_required("MINIO_ROOT_PASSWORD"),
        secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
    )
    store = MinioObjectStore(client, os.getenv("MINIO_BUCKET", "travel-lakehouse"))
    bronze_pins = _bronze_pins(store, args.manifest_key)
    bronze_reader = BronzeSnapshotReader(store)
    verification = list(bronze_reader.verify(bronze_pins))

    database = TrinoDatabase(ApiSettings.from_env())
    silver = TrinoSnapshotReader(database, page_size=args.page_size)
    review_pin = IcebergSnapshotPin("review_sentiment", args.review_snapshot)
    aspect_pin = IcebergSnapshotPin("review_aspect_sentiment", args.aspect_snapshot)
    run_pin = IcebergSnapshotPin("review_enrichment_run", args.run_snapshot)
    verification.extend(silver.verify(pin) for pin in (review_pin, aspect_pin, run_pin))

    paths = default_config_paths()
    _, pipeline_fp = load_validated("pipeline", paths["pipeline"])
    aspect_config, aspect_fp = load_validated(
        "aspect_keywords", paths["aspect_keywords"]
    )
    combined_config_fp = hashlib.sha256(
        f"{pipeline_fp}|{aspect_fp}".encode()
    ).hexdigest()
    mappings = {str(label): str(label) for label in aspect_config["aspects"]}
    taxonomy_fp = taxonomy_artifact_fingerprint(str(aspect_config["version"]), mappings)
    taxonomy = TaxonomyArtifact(
        str(aspect_config["version"]),
        mappings,
        taxonomy_fp,
        approved_for_publication=False,
    )
    code_paths = [
        Path("src/travel_intelligence/sentiment/enrichment.py"),
        Path("src/travel_intelligence/sentiment/contracts.py"),
        Path("scripts/sentiment/tripadvisor_enrich.py"),
        paths["pipeline"],
        paths["aspect_keywords"],
        paths["visobert"],
    ]
    report = reconcile_reuse(
        bronze_reviews=bronze_reader.reviews(bronze_pins),
        sentiments=silver.sentiments(review_pin),
        aspects=silver.aspects(aspect_pin),
        runs=silver.runs(run_pin),
        taxonomy=taxonomy,
        expected_taxonomy_fingerprint=taxonomy_fp,
        current_config_fingerprint=combined_config_fp,
        code_commit=args.code_commit,
        code_artifacts=_artifact_hashes(code_paths),
        snapshot_verification=verification,
    )
    print(json.dumps(report.to_dict(), ensure_ascii=False, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
