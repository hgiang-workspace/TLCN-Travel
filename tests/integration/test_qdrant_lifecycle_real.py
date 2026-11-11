"""Opt-in real services/model test using a bounded sample of pinned Silver data.

This verifies lifecycle with real HTTP, embeddings and disk state, not corpus
scale or a fresh complete Bronze/Silver installation. Server must be disposable.
"""

import copy
import json
import os
import subprocess
import sys
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest import SkipTest
from unittest.mock import patch
from urllib.parse import urlparse

from travel_intelligence.common.configuration import (
    default_config_paths,
    load_validated,
)
from travel_intelligence.qdrant.generation import (
    GenerationError,
    GenerationStore,
    generation_id,
    identity_contract,
    index_generation,
)
from travel_intelligence.qdrant.indexing import (
    MiniLMEmbedder,
    build_aspect_points,
    build_review_points,
)
from travel_intelligence.qdrant.provisioning import QdrantHttpClient, provision


class RealQdrantLifecycle(unittest.TestCase):
    def test_clean_start_rerun_interruption_recovery(self):
        if os.getenv("QDRANT_TEST_DISPOSABLE") != "1":
            raise SkipTest("explicit disposable Qdrant endpoint is required")
        endpoint = os.environ["QDRANT_TEST_URL"]
        if urlparse(endpoint).hostname != "qdrant-integration":
            self.fail("test endpoint must be the isolated qdrant-integration service")
        from scripts.qdrant.provision_minilm import provision_local_model
        from scripts.smoke.spark_iceberg_smoke import build_spark
        from travel_intelligence.qdrant.silver_v2 import read_inputs

        embedding, efp = load_validated(
            "embedding", default_config_paths()["embedding"]
        )
        config, _ = load_validated("qdrant", default_config_paths()["qdrant"])
        config = copy.deepcopy(config)
        suffix = uuid.uuid4().hex
        config["collections"] = {
            role: "integration_" + role + suffix for role in config["collections"]
        }
        snapshots = {
            name: int(os.environ["QDRANT_TEST_" + name.upper() + "_SNAPSHOT"])
            for name in ("review", "review_sentiment", "review_aspect_sentiment")
        }
        build_id = os.environ["QDRANT_TEST_SILVER_BUILD_ID"]
        api = QdrantHttpClient(endpoint, timeout=30)
        api.health()
        self.assertEqual(
            api._request("GET", "/collections")["result"]["collections"], []
        )
        with tempfile.TemporaryDirectory(
            prefix="qdrant-real-", dir=os.environ["QDRANT_TEST_WORKDIR"]
        ) as work:
            root = Path(work)
            first = provision_local_model(embedding, root / "model-a")
            second = provision_local_model(embedding, root / "model-b")
            self.assertEqual(first["fingerprint"], second["fingerprint"])
            self.assertEqual(
                provision_local_model(embedding, root / "model-a")["status"],
                "SKIP_EXISTING",
            )
            with patch.dict(os.environ, {"MINILM_MODEL_PATH": str(root / "model-a")}):
                model = MiniLMEmbedder(embedding, efp, root)
            spark = build_spark()
            try:
                reviews, aspects = read_inputs(spark, snapshots, build_id)
            finally:
                spark.stop()
            selected_aspect = aspects[0]
            selected = next(
                row
                for row in reviews
                if row["review_sentiment_id"] == selected_aspect["review_sentiment_id"]
            )
            identity = identity_contract(
                snapshots,
                build_id,
                embedding,
                efp,
                config["collections"],
                model_fingerprint=model.model_fingerprint,
            )
            gen = generation_id(identity)
            points = {
                "reviews": build_review_points([selected], model, generation=gen),
                "review_aspects": build_aspect_points(
                    [selected_aspect],
                    model,
                    generation=gen,
                    reviews_by_id={selected["review_sentiment_id"]: selected},
                ),
            }
            for collection in config["collections"].values():
                self.assertIsNone(api.collection(collection))
            provision(api, qdrant_config=config, embedding_config=embedding)
            state = root / "generations.json"
            self.assertFalse(state.exists())
            store = GenerationStore(state)
            with self.assertRaisesRegex(
                GenerationError, "injected failure after reviews"
            ):
                index_generation(
                    api,
                    store,
                    identity,
                    points,
                    execute_writes=True,
                    activate=True,
                    fail_after_reviews=True,
                )
            self.assertIsNone(store.load()["active"])
            with self.assertRaises(GenerationError):
                store.search_filter(
                    efp,
                    config["collections"],
                    model_fingerprint=model.model_fingerprint,
                )
            # Restart recovery in a different process, using only persisted
            # inputs/state and actual remote points, without parent memory.
            recovery = root / "recovery-inputs.json"
            recovery.write_text(json.dumps({"identity": identity, "points": points}))
            child = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    (
                        "import json,sys; "
                        "from travel_intelligence.qdrant.generation import "
                        "GenerationStore,index_generation; "
                        "from travel_intelligence.qdrant.provisioning import "
                        "QdrantHttpClient; "
                        "data=json.load(open(sys.argv[1])); "
                        "result=index_generation(QdrantHttpClient(sys.argv[3],timeout=30),"
                        "GenerationStore(sys.argv[2]),data['identity'],data['points'],"
                        "execute_writes=True,activate=True); "
                        "print(json.dumps(result))"
                    ),
                    str(recovery),
                    str(state),
                    endpoint,
                ],
                capture_output=True,
                text=True,
                timeout=120,
                check=True,
            )
            result = json.loads(child.stdout)
            self.assertEqual(result["status"], "ACTIVE")
            counts = {
                role: api.collection(name)["points_count"]
                for role, name in config["collections"].items()
            }
            self.assertTrue(
                index_generation(
                    api, GenerationStore(state), identity, points, execute_writes=True
                )["replayed"]
            )
            self.assertEqual(
                counts,
                {
                    role: api.collection(name)["points_count"]
                    for role, name in config["collections"].items()
                },
            )
            query_filter = GenerationStore(state).search_filter(
                efp, config["collections"], model_fingerprint=model.model_fingerprint
            )
            vector = model.encode(model.chunks("Khách sạn sạch sẽ"))[0]
            found = api.search_points(
                config["collections"]["reviews"],
                vector,
                limit=3,
                query_filter=query_filter,
            )
            self.assertTrue(found)
            self.assertTrue(all(p["payload"]["index_generation"] == gen for p in found))
            print(
                "REAL_QDRANT_LIFECYCLE_PASS", counts, "bounded_real_silver_sample=True"
            )


if __name__ == "__main__":
    unittest.main()
