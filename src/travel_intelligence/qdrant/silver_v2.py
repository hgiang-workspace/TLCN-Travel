"""Explicitly pinned Silver v2 inputs for TripAdvisor indexing."""

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from travel_intelligence.sentiment.contracts import text_hash
from travel_intelligence.sentiment.reuse_config import sha256_fingerprint


def load_silver_manifest(path):
    manifest = json.loads(Path(path).read_bytes())
    payload = {key: value for key, value in manifest.items() if key != "manifest_hash"}
    if manifest.get("manifest_hash") != sha256_fingerprint(payload):
        raise ValueError("Silver input manifest fingerprint mismatch")
    if manifest.get("state") not in {"READY", "VERIFIED_INPUTS"}:
        raise ValueError("Silver manifest is not verified/READY")
    snapshots = manifest.get("table_snapshots", {})
    required = {"review", "review_sentiment", "review_aspect_sentiment"}
    if not required <= set(snapshots) or not manifest.get("build_id"):
        raise ValueError("Silver input manifest lacks required pins/build")
    pins = {name: snapshots[name] for name in sorted(required)}
    if any(
        isinstance(v, bool) or not isinstance(v, int) or v <= 0 for v in pins.values()
    ):
        raise ValueError("Silver input manifest contains invalid snapshot IDs")
    return manifest["build_id"], pins


def read_inputs(
    spark: Any, snapshots: Mapping[str, int], build_id: str
) -> tuple[list[dict], list[dict]]:
    required = {"review", "review_sentiment", "review_aspect_sentiment"}
    if set(snapshots) != required or not build_id:
        raise ValueError("three exact Silver v2 snapshots and build ID are required")
    frames = {}
    for table in sorted(required):
        pin = snapshots[table]
        if isinstance(pin, bool) or not isinstance(pin, int) or pin <= 0:
            raise ValueError("snapshot IDs must be positive integers")
        frame = (
            spark.read.option("snapshot-id", pin)
            .format("iceberg")
            .load(f"travel.silver_v2.{table}")
        )
        if (
            frame.filter(
                frame.silver_build_id.isNull() | (frame.silver_build_id != build_id)
            )
            .limit(1)
            .count()
        ):
            raise ValueError("Silver v2 snapshot build ownership mismatch")
        frames[table] = frame
    reviews = {
        row["review_sk"]: row.asDict(recursive=True)
        for row in frames["review"].collect()
    }
    if len(reviews) != frames["review"].count():
        raise ValueError("duplicate review identity")
    output = []
    parents = {}
    prediction_ids = set()
    for raw in frames["review_sentiment"].collect():
        row = raw.asDict(recursive=True)
        review = reviews.get(row["review_sk"])
        if (
            review is None
            or review["enrichment_generation_id"] != row["enrichment_generation_id"]
        ):
            raise ValueError("sentiment has no matching review generation")
        identity = row.get("review_sentiment_id") or row.get(
            "legacy_review_sentiment_id"
        )
        if not identity or identity in prediction_ids:
            raise ValueError("missing or duplicate prediction identity")
        if row["input_text_hash"] != text_hash(review["review_text"]):
            raise ValueError("prediction input hash differs from review text")
        prediction_ids.add(identity)
        value = {
            **row,
            "review_sentiment_id": identity,
            "review_id": row["review_sk"],
            "review_text": review["review_text"],
            "review_text_hash": row["input_text_hash"],
            "source_record_sk": review["source_record_sk"],
            "place_id": review["place_id"],
            "source_id": "tripadvisor",
            "source_release_id": build_id,
            "text_basis": "review",
        }
        output.append(value)
        key = (row["review_sk"], row["enrichment_generation_id"])
        if key in parents:
            raise ValueError("duplicate review generation")
        parents[key] = value
    if len(output) != len(reviews):
        raise ValueError("eligible reviews and review sentiments do not reconcile")
    aspects = []
    seen = set()
    for raw in frames["review_aspect_sentiment"].collect():
        row = raw.asDict(recursive=True)
        parent = parents.get((row["review_sk"], row["enrichment_generation_id"]))
        identity = row.get("aspect_sentiment_id") or row.get(
            "legacy_aspect_sentiment_id"
        )
        if parent is None or not identity or identity in seen:
            raise ValueError("orphan, missing or duplicate aspect prediction")
        seen.add(identity)
        aspects.append(
            {
                **parent,
                **row,
                "review_sentiment_id": parent["review_sentiment_id"],
                "aspect_sentiment_id": identity,
                "aspect": row["aspect_code"],
                "text_basis": "review",
            }
        )
    return (
        sorted(output, key=lambda row: row["review_sentiment_id"]),
        sorted(aspects, key=lambda row: row["aspect_sentiment_id"]),
    )
