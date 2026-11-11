"""Search only ACTIVE Silver v2 through the shared read-only query service."""

import argparse
import json
import os
import sys

from travel_intelligence.qdrant.generation import GenerationError
from travel_intelligence.qdrant.search import SemanticSearchService


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("query")
    parser.add_argument("--state-file", default=os.getenv("QDRANT_GENERATION_STATE"))
    parser.add_argument(
        "--collection", choices=("reviews", "review_aspects"), default="reviews"
    )
    parser.add_argument("--top-k", type=int, default=10)
    args = parser.parse_args()
    if not args.state_file:
        parser.error("--state-file or QDRANT_GENERATION_STATE is required")
    try:
        service = SemanticSearchService.from_environment(state_file=args.state_file)
        mode = "aspects" if args.collection == "review_aspects" else "reviews"
        result = service.search(args.query, mode, args.top_k)
    except GenerationError as exc:
        parser.error(str(exc))
    except (OSError, ValueError, RuntimeError, KeyError, TypeError):
        parser.error(
            "semantic search unavailable or query invalid; check status/config"
        )
    print(
        json.dumps(
            {
                "generation": result["active_generation"],
                "latency_ms": result["latency_ms"],
            }
        ),
        file=sys.stderr,
    )
    print(
        json.dumps(
            [
                {
                    "id": hit["point_id"],
                    "score": hit["score"],
                    "payload": {
                        **{
                            k: v
                            for k, v in hit.items()
                            if k not in {"point_id", "score"}
                        },
                        "index_generation": result["active_generation"],
                        "embedding_model_fingerprint": result["model_fingerprint"],
                        "embedding_config_fingerprint": result["config_fingerprint"],
                        **({"aspect": hit["aspect_code"]} if mode == "aspects" else {}),
                    },
                }
                for hit in result[mode]
            ],
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
