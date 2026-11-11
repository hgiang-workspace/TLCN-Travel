"""Load local MiniLM and check a tiny bilingual sample; never index or activate."""

import json
from pathlib import Path
from time import perf_counter

from travel_intelligence.qdrant.indexing import MiniLMEmbedder, preflight_embeddings
from travel_intelligence.qdrant.provisioning import load_provisioning_configs


def main() -> None:
    started = perf_counter()
    _, config, fingerprint = load_provisioning_configs()
    embedder = MiniLMEmbedder(config, fingerprint, Path(__file__).resolve().parents[2])
    result = preflight_embeddings(
        embedder,
        (
            "Khách sạn sạch sẽ và nhân viên thân thiện.",
            "The hotel is clean and the staff are friendly.",
            "Món ăn ngon nhưng phục vụ chậm.",
            "Beautiful beach with clear water.",
        ),
    )
    print(
        json.dumps(
            {
                **result,
                "embedding_config_fingerprint": fingerprint,
                "elapsed_seconds": perf_counter() - started,
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
