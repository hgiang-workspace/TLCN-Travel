#!/usr/bin/env python3
"""Run a read-only native ViSoBERT sample from pinned TripAdvisor Bronze v2."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import resource
import time
from collections import Counter
from datetime import datetime
from pathlib import Path
from dataclasses import asdict

from minio import Minio

from travel_intelligence.common.configuration import (
    configuration_fingerprint,
    default_config_paths,
    load_validated,
)
from travel_intelligence.ingestion.bronze_read import (
    BronzeObjectPin,
    BronzeSnapshotReader,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.sentiment.enrichment import (
    AspectSegmenter,
    ViSoBERTClassifier,
)
from travel_intelligence.sentiment.native_v2 import (
    assemble_native_occurrences,
    model_artifact_fingerprint,
    native_preprocessing_contract,
    result_fingerprint,
    run_native_enrichment,
)
from travel_intelligence.sentiment.reuse_config import load_taxonomy_mapping

ROOT = Path(__file__).resolve().parents[2]
TAXONOMY = ROOT / "configs/enrichment/sentiment/taxonomy_mapping_v1.1.0.json"


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"required environment variable is missing: {name}")
    return value


def _hash(value: bytes) -> str:
    return "sha256:" + hashlib.sha256(value).hexdigest()


def _pin(store: MinioObjectStore, manifest_key: str) -> BronzeObjectPin:
    manifest_bytes = store.get(manifest_key)
    if manifest_bytes is None:
        raise RuntimeError(f"Bronze manifest is missing: {manifest_key}")
    manifest = json.loads(manifest_bytes)
    parquet_key = str(manifest.get("parquet_key") or "")
    parquet_bytes = store.get(parquet_key)
    if parquet_bytes is None:
        raise RuntimeError(f"Bronze Parquet is missing: {parquet_key}")
    return BronzeObjectPin(
        manifest_key,
        _hash(manifest_bytes),
        parquet_key,
        _hash(parquet_bytes),
    )


def _timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("--processed-at must be UTC-aware")
    return parsed


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest-key", action="append", required=True)
    parser.add_argument("--sample-size", type=int, default=8)
    parser.add_argument("--processed-at", required=True)
    parser.add_argument("--processing-run-id", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    if args.sample_size < 1:
        parser.error("--sample-size must be positive")
    return args


def main() -> int:
    args = parse_args()
    client = Minio(
        os.getenv("MINIO_ENDPOINT", "127.0.0.1:9000"),
        access_key=_required("MINIO_ROOT_USER"),
        secret_key=_required("MINIO_ROOT_PASSWORD"),
        secure=False,
    )
    store = MinioObjectStore(client, os.getenv("MINIO_BUCKET", "travel-lakehouse"))
    pins = tuple(_pin(store, key) for key in sorted(args.manifest_key))
    reader = BronzeSnapshotReader(store)
    occurrences = assemble_native_occurrences(reader, pins)
    if not occurrences:
        raise RuntimeError("pinned Bronze inputs have no review occurrences")

    paths = default_config_paths()
    pipeline, pipeline_fp = load_validated("pipeline", paths["pipeline"])
    keywords, keywords_fp = load_validated(
        "aspect_keywords", paths["aspect_keywords"]
    )
    model_config, model_config_fp = load_validated("visobert", paths["visobert"])
    taxonomy = load_taxonomy_mapping(TAXONOMY)
    config_fp = configuration_fingerprint(
        {
            "pipeline": pipeline_fp,
            "aspect_keywords": keywords_fp,
            "model": model_config_fp,
        }
    )
    classifier = ViSoBERTClassifier.from_config(
        model_config, model_config_fp, repository_root=ROOT
    )
    artifact_path = ROOT / str(model_config["model"]["local_artifact_path"])
    artifact_fp = model_artifact_fingerprint(artifact_path)
    started = time.perf_counter()
    result = run_native_enrichment(
        occurrences,
        classifier,
        AspectSegmenter(pipeline, keywords),
        config_fingerprint=config_fp,
        processing_run_id=args.processing_run_id,
        processed_at=_timestamp(args.processed_at),
        model_artifact_hash=artifact_fp,
        taxonomy_path=TAXONOMY,
    )
    elapsed = time.perf_counter() - started
    if args.execute_writes:
        output_dir = Path("/var/lib/travel-qdrant/b2b-sentiment-checkpoints")
        output_dir.mkdir(parents=True, exist_ok=True)

        checkpoint = {
            "processing_run_id": args.processing_run_id,
            "bronze_pins": [asdict(pin) for pin in pins],
            "config_fingerprint": config_fp,
            "result_fingerprint": result_fingerprint(result),
            "result": asdict(result),
        }

        def encode_timestamp(value):
            if isinstance(value, datetime):
                return value.isoformat()
            raise TypeError(f"Unsupported checkpoint type: {type(value)}")

        payload = json.dumps(
            checkpoint,
            ensure_ascii=False,
            sort_keys=True,
            default=encode_timestamp,
            allow_nan=False,
        )
        checkpoint_id = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        output_path = output_dir / f"{checkpoint_id}.json"

        if output_path.exists():
            if output_path.read_text(encoding="utf-8") != payload:
                raise RuntimeError("Checkpoint content mismatch")
        else:
            with output_path.open("x", encoding="utf-8") as handle:
                handle.write(payload)

        report_path = str(output_path)
    else:
        report_path = None



    
    review_confidences = [row.confidence for row in result.review_sentiments]
    aspect_confidences = [row.confidence for row in result.aspect_sentiments]
    report = {
        "mode": "read_only_native_sample",
        "bronze_pins": [pin.__dict__ for pin in pins],
        "checkpoint_path": report_path,
        "input_review_count": len(occurrences),
        "review_prediction_count": len(result.review_sentiments),
        "aspect_segment_count": len(result.aspect_segments),
        "aspect_winner_count": len(result.aspect_sentiments),
        "exclusion_count": len(result.exclusions),
        "exclusion_distribution": dict(
            sorted(Counter(row.reason_code for row in result.exclusions).items())
        ),
        "exclusion_reasons": sorted(
            {
                str(row.evidence.get("reason"))
                for row in result.exclusions
                if row.evidence.get("reason")
            }
        ),
        "review_distribution": dict(
            sorted(
                Counter(
                    row.sentiment_label for row in result.review_sentiments
                ).items()
            )
        ),
        "review_confidence_range": (
            [min(review_confidences), max(review_confidences)]
            if review_confidences
            else None
        ),
        "aspect_distribution": dict(
            sorted(Counter(row.aspect_code for row in result.aspect_sentiments).items())
        ),
        "aspect_confidence_range": (
            [min(aspect_confidences), max(aspect_confidences)]
            if aspect_confidences
            else None
        ),
        "generation_id": (
            result.review_sentiments[0].enrichment_generation_id
            if result.review_sentiments
            else None
        ),
        "result_fingerprint": result_fingerprint(result),
        "model": {
            "id": classifier.model_id,
            "configured_revision": model_config["model"]["revision"],
            "runtime_fingerprint": classifier.model_fingerprint,
            "artifact_fingerprint": artifact_fp,
            "artifact_files": sorted(
                item.relative_to(artifact_path).as_posix()
                for item in artifact_path.rglob("*")
                if item.is_file()
                and not any(
                    part.startswith(".")
                    for part in item.relative_to(artifact_path).parts
                )
                and item.name != "README.md"
            ),
        },
        "preprocessing": native_preprocessing_contract().__dict__,
        "taxonomy": {
            "version": taxonomy.artifact.version,
            "artifact_fingerprint": taxonomy.artifact_fingerprint,
            "mapping_fingerprint": taxonomy.mapping_fingerprint,
            "embedded_approval_status": taxonomy.approval_status,
            "native_publication_approved": False,
        },
        "elapsed_seconds": round(elapsed, 6),
        "reviews_per_second": round(len(occurrences) / elapsed, 6),
        "max_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    }
    print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
