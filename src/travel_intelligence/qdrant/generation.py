"""Single-host generation safety: deterministic identity and atomic JSON state."""

import fcntl
import hashlib
import json
import math
import os
import tempfile
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path

from travel_intelligence.qdrant.indexing import (
    point_id,
    sha256_text,
    upsert_with_retry,
    validate_vector,
)

CONTRACT_VERSION = "silver-v2-review-text-index-v3-json-confidence"
CHUNKING_VERSION = "token-aware-decode-recheck-v1"
ROLES = {"reviews", "review_aspects"}
TRANSITIONS = {
    "PREPARING": {"INDEXING", "FAILED"},
    "INDEXING": {"VERIFIED", "FAILED"},
    "FAILED": {"PREPARING"},
    "VERIFIED": {"ACTIVE", "PREPARING"},
    "ACTIVE": {"VERIFIED"},
}


class GenerationError(RuntimeError):
    def __init__(self, message, *, summary=None):
        super().__init__(message)
        self.summary = summary


def canonical(value):
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def fingerprint(value):
    return "sha256:" + hashlib.sha256(canonical(value)).hexdigest()


def identity_contract(
    snapshots,
    build_id,
    embedding,
    embedding_fingerprint,
    collections,
    *,
    model_fingerprint,
):
    required = {"review", "review_sentiment", "review_aspect_sentiment"}
    if set(snapshots) != required or any(
        isinstance(pin, bool) or not isinstance(pin, int) or pin <= 0
        for pin in snapshots.values()
    ):
        raise GenerationError("three positive Silver v2 snapshot IDs are required")
    if not build_id or set(collections) != ROLES or len(set(collections.values())) != 2:
        raise GenerationError("build ID and two distinct collections are required")
    if not isinstance(model_fingerprint, str) or not model_fingerprint.startswith(
        "sha256:"
    ):
        raise GenerationError("local artifact fingerprint is required")
    return {
        "contract_version": CONTRACT_VERSION,
        "source": "travel.silver_v2",
        "silver_build_id": build_id,
        "snapshots": dict(snapshots),
        "collections": dict(collections),
        "embedding_model_id": embedding["model"]["id"],
        "embedding_model_revision": embedding["model"]["revision"],
        "embedding_model_fingerprint": model_fingerprint,
        "model_provenance": "LOCAL_ARTIFACT_CONTENT",
        "declared_revision_verified": False,
        "embedding_config_fingerprint": embedding_fingerprint,
        "vector": dict(embedding["vector"]),
        "chunking": {
            "version": CHUNKING_VERSION,
            "max_seq_length": embedding["inference"]["max_seq_length"],
        },
        "text_basis": "review",
    }


def generation_id(identity):
    return "silver-v2-" + fingerprint(identity).split(":", 1)[1]


def transition(record, status):
    if status not in TRANSITIONS.get(record["status"], set()):
        raise GenerationError(f"invalid transition {record['status']} -> {status}")
    return {**record, "status": status}


class GenerationStore:
    """One durable state file and advisory lock shared by index/search processes.

    JSON replaces atomically, including the active pointer and lifecycle state.
    The parent directory must be persistent and shared on the single host.
    """

    def __init__(self, path):
        self.path = Path(path)

    @contextmanager
    def locked(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.with_suffix(self.path.suffix + ".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

    def load(self):
        if not self.path.exists():
            return {"version": 1, "active": None, "generations": {}}
        value = json.loads(self.path.read_bytes())
        if value.get("version") != 1 or not isinstance(value.get("generations"), dict):
            raise GenerationError("invalid generation state file")
        return value

    def save(self, state):
        data = canonical(state)
        fd, name = tempfile.mkstemp(prefix=".qdrant-state-", dir=self.path.parent)
        try:
            with os.fdopen(fd, "wb") as output:
                # The indexer owns the file; the API's supplemental group can
                # read every atomic replacement, never write or activate it.
                os.fchmod(output.fileno(), 0o640)
                output.write(data)
                output.flush()
                os.fsync(output.fileno())
            os.replace(name, self.path)
            directory = os.open(self.path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            if os.path.exists(name):
                os.unlink(name)

    def active(self, embedding_fingerprint, collections):
        state = self.load()
        record = state["generations"].get(state.get("active"))
        if record is None or record.get("status") != "ACTIVE":
            raise GenerationError("no ACTIVE Silver v2 Qdrant generation")
        identity = record["identity"]
        if (
            generation_id(identity) != state["active"]
            or identity["contract_version"] != CONTRACT_VERSION
            or identity["embedding_config_fingerprint"] != embedding_fingerprint
            or identity["collections"] != collections
            or set(record.get("verification", {})) != ROLES
        ):
            raise GenerationError("ACTIVE generation contract is incompatible")
        for summary in record["verification"].values():
            if (
                summary.get("expected") != summary.get("actual")
                or not isinstance(summary.get("expected"), int)
                or summary["expected"] < 0
                or any(
                    summary.get(key) != 0
                    for key in ("missing", "unexpected", "conflicting")
                )
                or not summary.get("ids_fingerprint")
                or not summary.get("payload_fingerprint")
                or summary.get("vector_dimension") != identity["vector"]["dimension"]
            ):
                raise GenerationError("ACTIVE generation verification is incomplete")
        return state["active"], record

    def search_filter(self, embedding_fingerprint, collections, *, model_fingerprint):
        return self.search_context(
            embedding_fingerprint, collections, model_fingerprint=model_fingerprint
        )[2]

    def search_context(self, embedding_fingerprint, collections, *, model_fingerprint):
        """Pin identity, response provenance and filter to one state-file read."""
        generation, record = self.active(embedding_fingerprint, collections)
        identity = record["identity"]
        if model_fingerprint != identity["embedding_model_fingerprint"]:
            raise GenerationError("local model artifacts differ from ACTIVE generation")
        query_filter = {
            "must": [
                {"key": "index_generation", "match": {"value": generation}},
                {"key": "text_basis", "match": {"value": "review"}},
                {
                    "key": "embedding_model_fingerprint",
                    "match": {"value": model_fingerprint},
                },
                {
                    "key": "embedding_config_fingerprint",
                    "match": {"value": embedding_fingerprint},
                },
            ]
        }
        return generation, record, query_filter


def payload_matches(actual, expected):
    if actual == expected:
        return True
    if not isinstance(actual, dict) or actual.keys() != expected.keys():
        return False
    differences = {key for key in expected if actual[key] != expected[key]}
    if differences != {"confidence"}:
        return False
    left, right = actual["confidence"], expected["confidence"]
    return (
        not isinstance(left, bool)
        and not isinstance(right, bool)
        and isinstance(left, (int, float))
        and isinstance(right, (int, float))
        and math.isfinite(left)
        and math.isfinite(right)
        and math.isclose(left, right, rel_tol=0.0, abs_tol=1e-12)
    )


def check_point(actual, expected, dimension):
    identity, vector, payload = expected
    if str(actual["id"]) != identity or not payload_matches(
        actual.get("payload"), payload
    ):
        raise GenerationError("conflicting point payload identity")
    observed = validate_vector(actual.get("vector", []), dimension)
    expected_vector = validate_vector(vector, dimension)
    # Qdrant stores float32 and normalizes Cosine vectors; tolerate roundoff only.
    if not all(
        math.isclose(a, b, rel_tol=1e-4, abs_tol=1e-5)
        for a, b in zip(observed, expected_vector, strict=True)
    ):
        raise GenerationError("conflicting point vector")


def expected_points(points, generation, dimension):
    result = {}
    chunks = {}
    for item in points:
        identity, vector, payload = item
        validate_vector(vector, dimension)
        if identity in result or payload.get("index_generation") != generation:
            raise GenerationError("duplicate point ID or generation mismatch")
        if payload.get("text_basis") != "review" or not all(
            payload.get(key)
            for key in (
                "embedding_model_fingerprint",
                "embedding_config_fingerprint",
                "chunk_text_hash",
            )
        ):
            raise GenerationError("missing point provenance/chunk identity")
        if not isinstance(payload.get("chunk_index"), int):
            raise GenerationError("invalid chunk index")
        index, count = payload["chunk_index"], payload.get("chunk_count")
        kind = "aspect" if payload.get("aspect_sentiment_id") else "review"
        prediction = payload.get(
            "aspect_sentiment_id" if kind == "aspect" else "review_sentiment_id"
        )
        if (
            isinstance(index, bool)
            or isinstance(count, bool)
            or not isinstance(count, int)
            or not 0 <= index < count
            or not prediction
            or point_id(generation, kind, prediction, index) != identity
            or not isinstance(payload.get("chunk_text"), str)
            or sha256_text(payload["chunk_text"]) != payload["chunk_text_hash"]
        ):
            raise GenerationError("invalid deterministic chunk identity")
        result[identity] = item
        key = (kind, prediction)
        previous_count, indices = chunks.setdefault(key, (count, set()))
        if previous_count != count:
            raise GenerationError("inconsistent chunk count")
        indices.add(index)
    for count, indices in chunks.values():
        if len(indices) != count or min(indices) != 0 or max(indices) != count - 1:
            raise GenerationError("incomplete expected document chunks")
    return result


def reconcile(api, collection, generation, points, dimension, *, complete):
    expected = expected_points(points, generation, dimension)
    actual_ids = set()
    unexpected = 0
    conflicting = 0
    for actual in api.scroll_generation(collection, generation):
        identity = str(actual["id"])
        if identity in actual_ids:
            conflicting += 1
        actual_ids.add(identity)
        if identity not in expected:
            unexpected += 1
            continue
        try:
            check_point(actual, expected[identity], dimension)
        except RuntimeError:
            conflicting += 1
    missing = set(expected) - actual_ids
    summary = {
        "expected": len(expected),
        "actual": len(actual_ids),
        "missing": len(missing),
        "unexpected": unexpected,
        "conflicting": conflicting,
        "vector_dimension": dimension,
        "ids_fingerprint": fingerprint(sorted(actual_ids)),
        "payload_fingerprint": fingerprint(
            [[key, expected[key][2]] for key in sorted(actual_ids & set(expected))]
        ),
    }
    if unexpected or conflicting or (complete and missing):
        raise GenerationError(
            f"generation verification failed: missing={len(missing)}, "
            f"unexpected={unexpected}, conflicting={conflicting}",
            summary=summary,
        )
    return summary, missing


def index_generation(
    api,
    store,
    identity,
    points_by_role,
    *,
    activate=False,
    execute_writes=False,
    fail_after_reviews=False,
    batch_size=256,
    upsert_retries=3,
):
    """No-op by default. Only a fully verified generation can become ACTIVE."""
    if (
        isinstance(upsert_retries, bool)
        or not isinstance(upsert_retries, int)
        or upsert_retries < 0
    ):
        raise GenerationError("upsert_retries must be a nonnegative integer")
    generation = generation_id(identity)
    if set(points_by_role) != ROLES or batch_size < 1:
        raise GenerationError("both point datasets and positive batch size required")
    dimension = identity["vector"]["dimension"]
    for role, points in points_by_role.items():
        expected_points(points, generation, dimension)
        for _, _, payload in points:
            if (
                payload["embedding_model_fingerprint"]
                != identity["embedding_model_fingerprint"]
                or payload["embedding_config_fingerprint"]
                != identity["embedding_config_fingerprint"]
                or payload.get("embedding_model_id") != identity["embedding_model_id"]
                or payload.get("embedding_model_revision")
                != identity["embedding_model_revision"]
                or payload.get("embedding_model_provenance") != "LOCAL_ARTIFACT_CONTENT"
                or payload.get("embedding_declared_revision_verified") is not False
            ):
                raise GenerationError("point embedding fingerprints mismatch")
            if (role == "review_aspects") != bool(payload.get("aspect_sentiment_id")):
                raise GenerationError("point dataset kind mismatch")
    if not execute_writes:
        return {"generation": generation, "writes": False}
    with store.locked():
        state = store.load()
        previous = state["generations"].get(generation)
        if previous and previous["identity"] != identity:
            raise GenerationError("generation identity collision")
        if previous and previous["status"] == "ACTIVE":
            try:
                for role, points in points_by_role.items():
                    reconcile(
                        api,
                        identity["collections"][role],
                        generation,
                        points,
                        dimension,
                        complete=True,
                    )
            except Exception as error:
                state["generations"][generation] = {
                    **previous,
                    "status": "FAILED",
                    "failure_type": type(error).__name__,
                }
                state["active"] = None
                store.save(state)
                raise
            return {"generation": generation, "status": "ACTIVE", "replayed": True}
        record = {"identity": identity, "status": "PREPARING", "verification": {}}
        if previous:
            record["recovered_from"] = previous["status"]
        state["generations"][generation] = record
        store.save(state)
        try:
            missing_by_role = {}
            # Check both collections before any upsert, including collisions with
            # points whose payload belongs to a different/legacy generation.
            for role, points in points_by_role.items():
                collection = identity["collections"][role]
                _, missing_by_role[role] = reconcile(
                    api,
                    collection,
                    generation,
                    points,
                    dimension,
                    complete=False,
                )
                expected = {point[0]: point for point in points}
                ids = sorted(expected)
                for start in range(0, len(ids), batch_size):
                    for actual in api.retrieve_points(
                        collection, ids[start : start + batch_size]
                    ):
                        check_point(actual, expected[str(actual["id"])], dimension)
            record = transition(record, "INDEXING")
            state["generations"][generation] = record
            store.save(state)
            for role in ("reviews", "review_aspects"):
                points = points_by_role[role]
                missing = missing_by_role[role]
                upsert_with_retry(
                    api,
                    identity["collections"][role],
                    [point for point in points if point[0] in missing],
                    batch_size=batch_size,
                    retries=upsert_retries,
                )
                summary, _ = reconcile(
                    api,
                    identity["collections"][role],
                    generation,
                    points,
                    dimension,
                    complete=True,
                )
                record["verification"][role] = summary
                store.save(state)
                if role == "reviews" and fail_after_reviews:
                    raise GenerationError("injected failure after reviews")
            record = transition(record, "VERIFIED")
            state["generations"][generation] = record
            store.save(state)
            if activate:
                activated = deepcopy(state)
                old = activated.get("active")
                if old:
                    activated["generations"][old] = transition(
                        activated["generations"][old], "VERIFIED"
                    )
                record = transition(record, "ACTIVE")
                activated["generations"][generation] = record
                activated["active"] = generation
                store.save(activated)
            return {"generation": generation, **record}
        except Exception as error:
            record["status"] = "FAILED"
            record["failure_type"] = type(error).__name__
            if isinstance(error, GenerationError):
                record["failure_reason"] = str(error)
                if error.summary:
                    record["failed_verification"] = error.summary
            state["generations"][generation] = record
            store.save(state)
            raise

def activate_generation(api, store, generation):
    """Activate an existing VERIFIED generation without indexing or upserts."""
    with store.locked():
        state = store.load()
        record = state["generations"].get(generation)

        if record is None:
            raise GenerationError("generation not found")
        if record.get("status") != "VERIFIED":
            raise GenerationError("generation must be VERIFIED before activation")

        identity = record["identity"]
        if generation_id(identity) != generation:
            raise GenerationError("generation identity mismatch")
        if identity.get("contract_version") != CONTRACT_VERSION:
            raise GenerationError("generation contract version mismatch")

        verification = record.get("verification", {})
        if set(verification) != ROLES:
            raise GenerationError("both roles must be verified")

        for role in sorted(ROLES):
            summary = verification[role]
            expected = summary.get("expected")

            if (
                not isinstance(expected, int)
                or isinstance(expected, bool)
                or expected < 0
                or summary.get("actual") != expected
                or any(
                    summary.get(key) != 0
                    for key in ("missing", "unexpected", "conflicting")
                )
                or summary.get("vector_dimension")
                != identity["vector"]["dimension"]
                or not summary.get("ids_fingerprint")
                or not summary.get("payload_fingerprint")
            ):
                raise GenerationError(f"incomplete verification: {role}")

            actual_ids = [
                str(point["id"])
                for point in api.scroll_generation(
                    identity["collections"][role], generation
                )
            ]
            if (
                len(actual_ids) != expected
                or len(set(actual_ids)) != expected
                or fingerprint(sorted(actual_ids))
                != summary["ids_fingerprint"]
            ):
                raise GenerationError(f"Qdrant points changed: {role}")

        old = state.get("active")
        if old:
            if old == generation:
                raise GenerationError("generation is already ACTIVE")
            old_record = state["generations"].get(old)
            if old_record is None or old_record.get("status") != "ACTIVE":
                raise GenerationError("inconsistent ACTIVE pointer")

        activated = deepcopy(state)
        if old:
            activated["generations"][old] = transition(
                activated["generations"][old], "VERIFIED"
            )

        activated["generations"][generation] = transition(
            activated["generations"][generation], "ACTIVE"
        )
        activated["active"] = generation
        store.save(activated)

        return {"generation": generation, "status": "ACTIVE"}
