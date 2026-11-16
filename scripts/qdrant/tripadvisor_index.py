"""Prepare or explicitly index pinned Silver v2 reviews and aspect winners.

Generation identity is derived from pinned inputs and processing contracts.
Activation is explicit and follows verification of both datasets.
"""

import argparse
import json
import os
import resource
import sys
import time
from pathlib import Path

# The standalone Spark driver can start outside the repository working directory.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from travel_intelligence.qdrant.generation import (
    GenerationStore,
    generation_id,
    identity_contract,
    index_generation,
)
from travel_intelligence.qdrant.indexing import (
    MiniLMEmbedder,
    build_aspect_points,
    build_review_points,
    local_model_fingerprint,
    local_model_path,
)
from travel_intelligence.qdrant.provisioning import (
    build_http_client,
    load_provisioning_configs,
    provision,
)
from travel_intelligence.qdrant.silver_v2 import load_silver_manifest, read_inputs


def progress(stage, **values):
    print(
        json.dumps(
            {
                "stage": stage,
                "unix_time": time.time(),
                "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                **values,
            },
            sort_keys=True,
        ),
        file=sys.stderr,
        flush=True,
    )


def build_spark():
    # Argument validation and offline CLI tests do not require PySpark installed.
    from scripts.smoke.spark_iceberg_smoke import build_spark as create_spark

    return create_spark()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-manifest", default=os.getenv("SILVER_READY_MANIFEST"))
    parser.add_argument("--silver-build-id")
    for name in ("review", "review-sentiment", "review-aspect-sentiment"):
        parser.add_argument(f"--{name}-snapshot", type=int)
    parser.add_argument("--state-file", default=os.getenv("QDRANT_GENERATION_STATE"))
    parser.add_argument("--activate", action="store_true")
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument(
        "--fail-fast",
        action="store_true",
        help="Zero upsert retries (one attempt); default retains three retries",
    )
    args = parser.parse_args()
    snapshots = {
        "review": args.review_snapshot,
        "review_sentiment": args.review_sentiment_snapshot,
        "review_aspect_sentiment": args.review_aspect_sentiment_snapshot,
    }
    if args.silver_manifest:
        if args.silver_build_id or any(v is not None for v in snapshots.values()):
            parser.error("manifest and manual pins cannot be combined")
        args.silver_build_id, snapshots = load_silver_manifest(args.silver_manifest)
    elif not args.silver_build_id or any(v is None for v in snapshots.values()):
        parser.error("provide a Silver READY manifest or all explicit pins")
    if args.execute_writes and not args.state_file:
        parser.error("--state-file or QDRANT_GENERATION_STATE is required for writes")
    if args.activate and not args.execute_writes:
        parser.error("--activate requires --execute-writes")
    config, embedding, fingerprint = load_provisioning_configs()
    artifact_fingerprint = local_model_fingerprint(
        local_model_path(embedding, Path(__file__).resolve().parents[2])
    )
    spark = build_spark()
    try:
        progress("read_silver")
        reviews, aspects = read_inputs(spark, snapshots, args.silver_build_id)
        progress("silver_verified", reviews=len(reviews), aspects=len(aspects))
        identity = identity_contract(
            snapshots,
            args.silver_build_id,
            embedding,
            fingerprint,
            config["collections"],
            model_fingerprint=artifact_fingerprint,
        )
        generation = generation_id(identity)
        report = {
            "review_count": len(reviews),
            "aspect_count": len(aspects),
            "snapshots": snapshots,
            "silver_build_id": args.silver_build_id,
            "index_generation": generation,
            "identity": identity,
            "text_basis": "review",
            "published": False,
            "upsert_retries": 0 if args.fail_fast else 3,
        }
        if not args.execute_writes:
            print(json.dumps(report, sort_keys=True))
            return
        embedder = MiniLMEmbedder(
            embedding, fingerprint, Path(__file__).resolve().parents[2]
        )
        progress("model_loaded", generation=generation)
        if embedder.model_fingerprint != artifact_fingerprint:
            raise RuntimeError("model artifacts changed after generation preparation")
        review_points = build_review_points(
            reviews,
            embedder,
            generation=generation,
        )
        progress("reviews_embedded", points=len(review_points))
        aspect_points = build_aspect_points(
            aspects,
            embedder,
            generation=generation,
            reviews_by_id={row["review_sentiment_id"]: row for row in reviews},
        )
        progress("aspects_embedded", points=len(aspect_points))
        client = build_http_client(config)
        client.health()
        provision(client, qdrant_config=config, embedding_config=embedding)
        progress("indexing_start")
        result = index_generation(
            client,
            GenerationStore(args.state_file),
            identity,
            {"reviews": review_points, "review_aspects": aspect_points},
            activate=args.activate,
            execute_writes=True,
            batch_size=int(config["indexing"]["batch_size"]),
            upsert_retries=0 if args.fail_fast else 3,
        )
        progress("indexing_complete", status=result["status"])
        print(json.dumps(result, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
