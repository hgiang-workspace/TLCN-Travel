"""Bootstrap a verified input handoff for an already-committed Silver build.

Future builds emit their READY manifest via SILVER_READY_MANIFEST automatically.
This read-only catalog command covers older builds without a persisted handoff.
"""

import argparse

from scripts.qdrant.tripadvisor_index import build_spark
from travel_intelligence.common.atomic_json import write_json
from travel_intelligence.qdrant.silver_v2 import read_inputs
from travel_intelligence.sentiment.reuse_config import sha256_fingerprint


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-id", required=True)
    parser.add_argument("--output", required=True)
    for name in ("review", "review-sentiment", "review-aspect-sentiment"):
        parser.add_argument("--" + name + "-snapshot", type=int, required=True)
    args = parser.parse_args()
    snapshots = {
        "review": args.review_snapshot,
        "review_sentiment": args.review_sentiment_snapshot,
        "review_aspect_sentiment": args.review_aspect_sentiment_snapshot,
    }
    spark = build_spark()
    try:
        reviews, aspects = read_inputs(spark, snapshots, args.build_id)
        payload = {
            "contract": "verified-silver-inputs-v1",
            "state": "VERIFIED_INPUTS",
            "build_id": args.build_id,
            "table_snapshots": snapshots,
            "review_documents": len(reviews),
            "aspect_documents": len(aspects),
        }
        write_json(
            args.output, {**payload, "manifest_hash": sha256_fingerprint(payload)}
        )
        print("VERIFIED_SILVER_HANDOFF", args.output, len(reviews), len(aspects))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
