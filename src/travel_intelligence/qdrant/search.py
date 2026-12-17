"""Read-only query orchestration shared by FastAPI and the search CLI."""

from __future__ import annotations

import math
import os
from copy import deepcopy
from pathlib import Path
from threading import Lock
from time import perf_counter
from typing import Any

from travel_intelligence.qdrant.generation import GenerationStore
from travel_intelligence.qdrant.indexing import (
    MiniLMEmbedder,
    local_model_fingerprint,
    local_model_path,
    point_id,
    sha256_text,
)
from travel_intelligence.qdrant.provisioning import (
    _validate_vector,
    build_http_client,
    load_provisioning_configs,
)


class SemanticUnavailable(RuntimeError):
    """Dependency or generation cannot be used safely; no fallback permitted."""


class SemanticQueryError(ValueError):
    """Query is invalid or exceeds the model token budget."""


class SemanticSearchService:
    """One loaded query model per process; no indexing/provisioning capabilities.

    The model directory must be immutable to this process. Its content hash is
    verified at initialization and compared with ACTIVE on every operation.
    """

    def __init__(self, store, embedder, client, collections, config_fingerprint):
        self.store = store
        self.embedder = embedder
        self.client = client
        self.collections = dict(collections)
        self.config_fingerprint = config_fingerprint
        self._inference = Lock()

    @classmethod
    def from_environment(cls, *, state_file=None, timeout=5.0):
        config, embedding, fingerprint = load_provisioning_configs()
        path = state_file or os.getenv("QDRANT_GENERATION_STATE")
        if not path:
            raise SemanticUnavailable("semantic search is unavailable")
        store = GenerationStore(path)
        store.active(fingerprint, config["collections"])
        root = Path(__file__).resolve().parents[3]
        artifact = local_model_fingerprint(local_model_path(embedding, root))
        store.search_context(
            fingerprint, config["collections"], model_fingerprint=artifact
        )
        embedder = MiniLMEmbedder(embedding, fingerprint, root)
        if embedder.model_fingerprint != artifact:
            raise SemanticUnavailable("semantic search is unavailable")
        return cls(
            store,
            embedder,
            build_http_client(config, timeout=timeout),
            config["collections"],
            fingerprint,
        )

    def _context(self):
        try:
            return self.store.search_context(
                self.config_fingerprint,
                self.collections,
                model_fingerprint=self.embedder.model_fingerprint,
            )
        except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
            raise SemanticUnavailable("semantic search is unavailable") from exc

    @staticmethod
    def _metadata(generation, record):
        identity = record["identity"]
        return {
            "active_generation": generation,
            "silver_build_id": identity["silver_build_id"],
            "silver_snapshots": identity["snapshots"],
            "model_id": identity["embedding_model_id"],
            "model_revision": identity["embedding_model_revision"],
            "model_fingerprint": identity["embedding_model_fingerprint"],
            "config_fingerprint": identity["embedding_config_fingerprint"],
            "declared_revision_verified": False,
            "text_basis": identity["text_basis"],
        }

    def query_metadata(self):
        generation, record, _ = self._context()
        return self._metadata(generation, record)

    def status(self) -> dict[str, Any]:
        try:
            generation, record, _ = self._context()
            self.client.health()
            vector = record["identity"]["vector"]
            for name in self.collections.values():
                collection = self.client.collection(name)
                if collection is None:
                    raise SemanticUnavailable("collection unavailable")
                _validate_vector(
                    name,
                    collection,
                    {
                        "size": vector["dimension"],
                        "distance": vector["distance"],
                        "datatype": vector["datatype"],
                    },
                )
            return {
                "ready": True,
                "reason": None,
                "model_compatible": True,
                **self._metadata(generation, record),
                "vector_dimension": vector["dimension"],
                "processing_contract": record["identity"]["contract_version"],
                "verified_point_counts": {
                    role: summary["actual"]
                    for role, summary in record["verification"].items()
                },
                "verification_basis": "persisted_index_verification",
            }
        except (OSError, ValueError, RuntimeError, KeyError, TypeError):
            return {
                "ready": False,
                "reason": "semantic_unavailable",
                "model_compatible": False,
            }

    def _hit(self, raw, generation, role):
        payload = raw["payload"]
        expected = {
            "index_generation": generation,
            "text_basis": "review",
            "embedding_model_fingerprint": self.embedder.model_fingerprint,
            "embedding_config_fingerprint": self.config_fingerprint,
        }
        if any(payload.get(k) != value for k, value in expected.items()):
            raise SemanticUnavailable("result identity mismatch")
        aspect = role == "aspects"
        prediction = payload["aspect_sentiment_id" if aspect else "review_sentiment_id"]
        index, count = payload["chunk_index"], payload["chunk_count"]
        text = payload["chunk_text"]
        if (
            isinstance(index, bool)
            or not isinstance(index, int)
            or isinstance(count, bool)
            or not isinstance(count, int)
            or not 0 <= index < count
            or not isinstance(text, str)
            or not text
            or sha256_text(text) != payload["chunk_text_hash"]
            or str(raw["id"])
            != point_id(generation, "aspect" if aspect else "review", prediction, index)
            or not math.isfinite(float(raw["score"]))
            or not math.isfinite(float(payload["confidence"]))
        ):
            raise SemanticUnavailable("invalid result chunk")
        fields = (
            "review_id",
            "place_id",
            "review_sentiment_id",
            "source_id",
            "source_record_sk",
            "sentiment",
            "confidence",
            "chunk_text",
            "chunk_index",
            "chunk_count",
            "chunk_text_hash",
            "text_basis",
        )
        hit = {key: payload[key] for key in fields}
        if not all(
            hit[key] for key in ("review_id", "place_id", "review_sentiment_id")
        ):
            raise SemanticUnavailable("missing result identity")
        hit.update(
            point_id=str(raw["id"]),
            score=float(raw["score"]),
            aspect_sentiment_id=payload.get("aspect_sentiment_id") if aspect else None,
            aspect_code=payload["aspect"] if aspect else None,
        )
        return hit

    def search(
        self,
        query: str,
        mode="reviews",
        top_k=10,
        *,
        source_record_sks=None,
        expected_generation=None,
    ) -> dict[str, Any]:
        started = perf_counter()
        if (
            not isinstance(query, str)
            or not query.strip()
            or mode not in {"reviews", "aspects", "both"}
            or isinstance(top_k, bool)
            or not isinstance(top_k, int)
            or not 1 <= top_k <= 100
        ):
            raise SemanticQueryError(
                "nonempty query, valid mode and top_k 1..100 required"
            )
        generation, record, query_filter = self._context()
        if expected_generation is not None and generation != expected_generation:
            raise SemanticUnavailable("ACTIVE generation changed")
        allowed = None
        if source_record_sks is not None:
            if (
                not isinstance(source_record_sks, (list, tuple))
                or not source_record_sks
                or any(not isinstance(key, str) or not key for key in source_record_sks)
            ):
                raise SemanticQueryError("nonempty source record scope required")
            allowed = set(source_record_sks)
            query_filter = deepcopy(query_filter)
            query_filter.setdefault("must", []).append(
                {
                    "key": "source_record_sk",
                    "match": {"any": sorted(allowed)},
                }
            )
        try:
            # Serialize model access, not HTTP requests or generation-state reads.
            with self._inference:
                chunks = self.embedder.chunks(query.strip())
                if len(chunks) != 1:
                    raise SemanticQueryError("query exceeds one embedding chunk")
                vector = self.embedder.encode(chunks)[0]
            embedded = perf_counter()
            groups: dict[str, list] = {"reviews": [], "aspects": []}
            for role in groups:
                if mode not in {role, "both"}:
                    continue
                key = "review_aspects" if role == "aspects" else "reviews"
                points = self.client.search_points(
                    self.collections[key],
                    vector,
                    limit=top_k,
                    query_filter=query_filter,
                )
                if len(points) > top_k or len({str(p["id"]) for p in points}) != len(
                    points
                ):
                    raise SemanticUnavailable("invalid result identities")
                groups[role] = sorted(
                    [self._hit(point, generation, role) for point in points],
                    key=lambda hit: (-hit["score"], hit["point_id"]),
                )
                if allowed is not None and any(
                    hit["source_record_sk"] not in allowed for hit in groups[role]
                ):
                    raise SemanticUnavailable("result outside requested source scope")
            if expected_generation is not None and self._context()[0] != generation:
                raise SemanticUnavailable("ACTIVE generation changed during search")
            finished = perf_counter()
            return {
                **self._metadata(generation, record),
                **groups,
                "mode": mode,
                "top_k": top_k,
                "latency_ms": {
                    "embedding": (embedded - started) * 1000,
                    "qdrant": (finished - embedded) * 1000,
                    "total": (finished - started) * 1000,
                },
            }
        except SemanticQueryError:
            raise
        except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
            raise SemanticUnavailable("semantic search is unavailable") from exc
