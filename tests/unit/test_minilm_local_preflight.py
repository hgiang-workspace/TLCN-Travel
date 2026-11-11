import math

import pytest

from travel_intelligence.qdrant.indexing import (
    IndexingError,
    TextChunk,
    local_model_fingerprint,
    preflight_embeddings,
)


def artifact(root):
    root.mkdir()
    for name in ("model.safetensors", "tokenizer.json", "config.json"):
        (root / name).write_bytes(b"fixture artifact")
    (root / "1_Pooling").mkdir()
    (root / "1_Pooling/config.json").write_text('{"mean":true}')
    return root


def test_fingerprint_uses_content_and_relative_names(tmp_path):
    first = artifact(tmp_path / "first")
    second = artifact(tmp_path / "second")
    assert local_model_fingerprint(first) == local_model_fingerprint(second)
    (second / "README.md").write_text("documentation")
    (second / ".cache").mkdir()
    (second / ".cache/lock").write_text("mutable cache")
    assert local_model_fingerprint(first) == local_model_fingerprint(second)


@pytest.mark.parametrize(
    "file",
    [
        "model.safetensors",
        "tokenizer.json",
        "config.json",
        "1_Pooling/config.json",
    ],
)
def test_each_inference_artifact_changes_fingerprint(tmp_path, file):
    root = artifact(tmp_path / "local")
    before = local_model_fingerprint(root)
    (root / file).write_bytes(b"changed artifact")
    assert local_model_fingerprint(root) != before


def test_missing_local_artifacts_fail_without_remote_fallback(tmp_path):
    with pytest.raises(IndexingError, match="missing"):
        local_model_fingerprint(tmp_path / "absent")
    with pytest.raises(IndexingError, match="empty"):
        local_model_fingerprint(tmp_path)


class FakeEmbedder:
    dimension = 384
    normalize = True
    model_fingerprint = "sha256:actual-local-content"
    revision = "declared-reference"

    def __init__(self):
        self.calls = 0
        self.vector = [1.0] + [0.0] * 383
        self.second = None

    def chunks(self, text):
        return (TextChunk(0, 1, text, "fixture-hash"),)

    def encode(self, chunks):
        self.calls += 1
        value = self.second if self.calls == 2 and self.second else self.vector
        return tuple(list(value) for _ in chunks)


def test_small_preflight_preserves_local_provenance():
    result = preflight_embeddings(FakeEmbedder(), ["Tiếng Việt", "English"])
    assert result["status"] == "PASS"
    assert result["dimension"] == 384
    assert result["sample_inputs"] == result["sample_chunks"] == 2
    assert result["max_repeat_absolute_delta"] == 0
    assert result["max_l2_norm_error"] == 0
    assert result["declared_revision_verified"] is False
    assert result["model_provenance"] == "LOCAL_ARTIFACT_CONTENT"


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf])
def test_preflight_rejects_nonfinite_vectors(value):
    embedder = FakeEmbedder()
    embedder.vector[0] = value
    with pytest.raises(IndexingError, match="non-finite"):
        preflight_embeddings(embedder, ["fixture"])


def test_preflight_rejects_unnormalized_vectors():
    embedder = FakeEmbedder()
    embedder.vector[0] = 2.0
    with pytest.raises(IndexingError, match="normalized"):
        preflight_embeddings(embedder, ["fixture"])


def test_preflight_rejects_unstable_embeddings():
    embedder = FakeEmbedder()
    embedder.second = [0.0, 1.0] + [0.0] * 382
    with pytest.raises(IndexingError, match="tolerance"):
        preflight_embeddings(embedder, ["fixture"])


def test_preflight_allows_float32_roundoff():
    embedder = FakeEmbedder()
    embedder.second = [1.00000001] + [0.00000001] * 383
    assert preflight_embeddings(embedder, ["fixture"])["status"] == "PASS"


def test_preflight_rejects_wrong_dimension():
    embedder = FakeEmbedder()
    embedder.dimension = 768
    with pytest.raises(IndexingError, match="384"):
        preflight_embeddings(embedder, ["fixture"])
