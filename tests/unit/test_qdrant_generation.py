from copy import deepcopy
from pathlib import Path

import pytest

from travel_intelligence.qdrant.generation import (
    GenerationError,
    GenerationStore,
    generation_id,
    identity_contract,
    index_generation,
    payload_matches,
    reconcile,
    transition,
)
from travel_intelligence.qdrant.indexing import point_id, sha256_text


def contract():
    return identity_contract(
        {"review": 11, "review_sentiment": 22, "review_aspect_sentiment": 33},
        "build-1",
        {
            "model": {"id": "model", "revision": "rev"},
            "vector": {"dimension": 2, "normalize": True, "distance": "Cosine"},
            "inference": {"max_seq_length": 128},
        },
        "config-fp",
        {"reviews": "reviews", "review_aspects": "aspects"},
        model_fingerprint="sha256:local-artifacts",
    )


def datasets(identity):
    generation = generation_id(identity)
    result = {}
    for role, kind in (("reviews", "review"), ("review_aspects", "aspect")):
        prediction = kind + "-prediction"
        payload = {
            "index_generation": generation,
            "text_basis": "review",
            "review_sentiment_id": "review-prediction",
            "embedding_model_fingerprint": identity["embedding_model_fingerprint"],
            "embedding_config_fingerprint": identity["embedding_config_fingerprint"],
            "embedding_model_id": identity["embedding_model_id"],
            "embedding_model_revision": identity["embedding_model_revision"],
            "embedding_model_provenance": "LOCAL_ARTIFACT_CONTENT",
            "embedding_declared_revision_verified": False,
            "chunk_index": 0,
            "chunk_count": 1,
            "chunk_text": "safe fixture",
            "chunk_text_hash": sha256_text("safe fixture"),
        }
        if kind == "aspect":
            payload["aspect_sentiment_id"] = prediction
        result[role] = [
            (point_id(generation, kind, prediction, 0), [1.0, 0.0], payload)
        ]
    return result


class FakeApi:
    def __init__(self):
        self.data = {"reviews": {}, "aspects": {}}
        self.writes = []
        self.retrievals = []

    def scroll_generation(self, name, generation):
        return [
            deepcopy(value)
            for value in self.data[name].values()
            if value["payload"].get("index_generation") == generation
        ]

    def retrieve_points(self, name, ids):
        self.retrievals.append((name, list(ids)))
        return [deepcopy(self.data[name][key]) for key in ids if key in self.data[name]]

    def upsert_points(self, name, points):
        self.writes.append((name, deepcopy(points)))
        for value in points:
            self.data[name][value["id"]] = deepcopy(value)


def run(api, store, identity=None, **kwargs):
    identity = identity or contract()
    return index_generation(
        api,
        store,
        identity,
        datasets(identity),
        execute_writes=True,
        **kwargs,
    )


def test_identity_is_input_only_and_order_independent():
    identity = contract()
    assert generation_id(identity) == (
        "silver-v2-e76e88edb5fede554e546eaf26e049ffe177b56c16daece5e8db3888dfc23053"
    )
    assert generation_id(identity) == generation_id(
        dict(reversed(list(identity.items())))
    )
    assert generation_id(identity).startswith("silver-v2-")
    for change in (
        {"snapshots": {**identity["snapshots"], "review": 99}},
        {"embedding_model_revision": "new"},
        {"embedding_model_id": "new"},
        {"chunking": {**identity["chunking"], "max_seq_length": 256}},
        {"contract_version": "new"},
        {"embedding_config_fingerprint": "new"},
        {"embedding_model_fingerprint": "sha256:other-local-content"},
    ):
        assert generation_id({**identity, **change}) != generation_id(identity)


def test_lifecycle_rejects_premature_activation():
    for status in ("PREPARING", "INDEXING", "FAILED"):
        with pytest.raises(GenerationError, match="invalid transition"):
            transition({"status": status}, "ACTIVE")
    record = {"status": "PREPARING"}
    for status in ("INDEXING", "VERIFIED", "ACTIVE"):
        record = transition(record, status)
    assert record["status"] == "ACTIVE"


def test_no_write_default(tmp_path):
    api = FakeApi()
    store = GenerationStore(tmp_path / "state.json")
    identity = contract()
    result = index_generation(api, store, identity, datasets(identity))
    assert result["writes"] is False
    assert not store.path.exists()
    assert api.writes == api.retrievals == []


def test_failure_resume_restart_and_no_duplicate_upsert(tmp_path):
    path = tmp_path / "state.json"
    api = FakeApi()
    store = GenerationStore(path)
    with pytest.raises(GenerationError, match="injected"):
        run(api, store, fail_after_reviews=True, activate=True)
    assert store.load()["generations"][generation_id(contract())]["status"] == "FAILED"
    with pytest.raises(GenerationError, match="no ACTIVE"):
        store.active("config-fp", contract()["collections"])
    assert len(api.data["reviews"]) == 1
    assert len(api.data["aspects"]) == 0
    run(api, GenerationStore(path), activate=True)
    assert len(api.writes) == 2
    result = run(api, GenerationStore(path), activate=True)
    assert result["replayed"] is True
    assert len(api.writes) == 2
    assert GenerationStore(path).active("config-fp", contract()["collections"])[
        0
    ] == generation_id(contract())


def test_verified_is_not_search_visible_without_activation(tmp_path):
    store = GenerationStore(tmp_path / "state.json")
    api = FakeApi()
    assert run(api, store)["status"] == "VERIFIED"
    with pytest.raises(GenerationError, match="no ACTIVE"):
        store.active("config-fp", contract()["collections"])
    assert run(api, store, activate=True)["status"] == "ACTIVE"
    assert len(api.writes) == 2


@pytest.mark.parametrize(
    "defect", ["missing", "unexpected", "payload", "vector", "dimension"]
)
def test_reconciliation_detects_corruption(tmp_path, defect):
    api = FakeApi()
    identity = contract()
    run(api, GenerationStore(tmp_path / "state.json"))
    points = datasets(identity)["reviews"]
    key = points[0][0]
    if defect == "missing":
        del api.data["reviews"][key]
    elif defect == "unexpected":
        api.data["reviews"]["extra"] = {**api.data["reviews"][key], "id": "extra"}
    elif defect == "payload":
        api.data["reviews"][key]["payload"]["chunk_text_hash"] = "wrong"
    elif defect == "vector":
        api.data["reviews"][key]["vector"] = [0.0, 1.0]
    else:
        api.data["reviews"][key]["vector"] = [1.0]
    with pytest.raises(RuntimeError):
        reconcile(api, "reviews", generation_id(identity), points, 2, complete=True)


def test_legacy_collision_rejected_before_any_write(tmp_path):
    api = FakeApi()
    points = datasets(contract())["review_aspects"]
    key, vector, payload = points[0]
    api.data["aspects"][key] = {
        "id": key,
        "vector": vector,
        "payload": {**payload, "index_generation": "legacy"},
    }
    with pytest.raises(GenerationError, match="conflicting"):
        run(api, GenerationStore(tmp_path / "state.json"), activate=True)
    assert not api.writes
    assert api.data["aspects"][key]["payload"]["index_generation"] == "legacy"


def test_failed_new_generation_keeps_previous_active(tmp_path):
    store = GenerationStore(tmp_path / "state.json")
    api = FakeApi()
    identity = contract()
    run(api, store, activate=True)
    changed = {**identity, "snapshots": {**identity["snapshots"], "review": 99}}
    with pytest.raises(GenerationError):
        run(api, store, changed, activate=True, fail_after_reviews=True)
    assert store.active("config-fp", identity["collections"])[0] == generation_id(
        identity
    )


def test_legacy_points_are_ignored_and_active_config_is_bound(tmp_path):
    api = FakeApi()
    api.data["reviews"]["legacy"] = {
        "id": "legacy",
        "payload": {"index_generation": "old"},
        "vector": [1.0, 0.0],
    }
    store = GenerationStore(tmp_path / "state.json")
    result = run(api, store, activate=True)
    assert result["verification"]["reviews"]["actual"] == 1
    assert "legacy" in api.data["reviews"]
    with pytest.raises(GenerationError, match="incompatible"):
        store.active("wrong-config", contract()["collections"])


def test_float32_roundoff_is_allowed(tmp_path):
    api = FakeApi()
    identity = contract()
    run(api, GenerationStore(tmp_path / "state.json"))
    point = next(iter(api.data["reviews"].values()))
    point["vector"] = [1.00000001, 0.00000001]
    reconcile(
        api,
        "reviews",
        generation_id(identity),
        datasets(identity)["reviews"],
        2,
        complete=True,
    )


def test_corrupt_state_and_missing_active_fail_closed(tmp_path):
    path = tmp_path / "state.json"
    store = GenerationStore(path)
    with pytest.raises(GenerationError, match="no ACTIVE"):
        store.active("config-fp", contract()["collections"])
    path.write_text('{"version":99,"generations":{}}')
    with pytest.raises(GenerationError, match="invalid generation"):
        store.load()


def test_search_filter_only_exposes_active_generation(tmp_path):
    store = GenerationStore(tmp_path / "state.json")
    api = FakeApi()
    identity = contract()
    run(api, store, activate=True)
    pending = {**identity, "snapshots": {**identity["snapshots"], "review": 99}}
    run(api, store, pending)
    result = store.search_filter(
        "config-fp",
        identity["collections"],
        model_fingerprint=identity["embedding_model_fingerprint"],
    )
    filters = {entry["key"]: entry["match"]["value"] for entry in result["must"]}
    assert filters["index_generation"] == generation_id(identity)
    assert filters["text_basis"] == "review"
    assert filters["embedding_config_fingerprint"] == "config-fp"
    assert (
        filters["embedding_model_fingerprint"]
        == identity["embedding_model_fingerprint"]
    )


def test_activation_demotes_previous_only_after_both_datasets_verified(tmp_path):
    store = GenerationStore(tmp_path / "state.json")
    api = FakeApi()
    identity = contract()
    run(api, store, activate=True)
    new = {**identity, "snapshots": {**identity["snapshots"], "review": 99}}
    run(api, store, new, activate=True)
    state = GenerationStore(store.path).load()
    assert state["active"] == generation_id(new)
    assert state["generations"][generation_id(identity)]["status"] == "VERIFIED"
    assert state["generations"][generation_id(new)]["status"] == "ACTIVE"


def test_search_rejects_other_local_artifacts_with_same_config(tmp_path):
    store = GenerationStore(tmp_path / "state.json")
    run(FakeApi(), store, activate=True)
    with pytest.raises(GenerationError, match="artifacts differ"):
        store.search_filter(
            "config-fp",
            contract()["collections"],
            model_fingerprint="sha256:different-artifacts",
        )


def test_killed_process_partial_index_can_resume(tmp_path):
    store = GenerationStore(tmp_path / "state.json")
    api = FakeApi()
    identity = contract()
    generation = generation_id(identity)
    points = datasets(identity)["reviews"]
    api.upsert_points(
        "reviews",
        [
            {"id": key, "vector": vector, "payload": payload}
            for key, vector, payload in points
        ],
    )
    with store.locked():
        store.save(
            {
                "version": 1,
                "active": None,
                "generations": {
                    generation: {
                        "identity": identity,
                        "status": "INDEXING",
                        "verification": {},
                    },
                },
            }
        )
    run(api, GenerationStore(store.path), activate=True)
    assert len(api.writes) == 2
    assert store.load()["generations"][generation]["recovered_from"] == "INDEXING"


def test_failed_active_revalidation_hides_corrupt_generation(tmp_path):
    store = GenerationStore(tmp_path / "state.json")
    api = FakeApi()
    run(api, store, activate=True)
    api.data["aspects"].clear()
    with pytest.raises(GenerationError, match="missing"):
        run(api, store)
    with pytest.raises(GenerationError, match="no ACTIVE"):
        store.search_filter(
            "config-fp",
            contract()["collections"],
            model_fingerprint="sha256:local-artifacts",
        )


def test_batch_http_requests_and_scroll_pagination():
    from unittest.mock import Mock

    from travel_intelligence.qdrant.provisioning import QdrantHttpClient

    api = QdrantHttpClient("http://unused")
    api._request = Mock(
        side_effect=[
            {"result": [{"id": "one"}, {"id": "two"}]},
            {"result": {"points": [{"id": "one"}], "next_page_offset": "one"}},
            {"result": {"points": [{"id": "two"}], "next_page_offset": None}},
        ]
    )
    assert len(api.retrieve_points("reviews", ["one", "two"])) == 2
    assert api._request.call_count == 1
    assert len(list(api.scroll_generation("reviews", "gen", batch_size=1))) == 2
    calls = api._request.call_args_list
    assert calls[1].args[2]["with_vector"] is True
    assert "offset" not in calls[1].args[2]
    assert calls[2].args[2]["offset"] == "one"
    assert calls[2].args[2]["filter"]["must"][0]["match"]["value"] == "gen"


def test_batch_collision_reads_are_bounded(tmp_path):
    api = FakeApi()
    run(api, GenerationStore(tmp_path / "state.json"), batch_size=1)
    assert len(api.retrievals) == 2
    assert all(len(ids) <= 1 for _, ids in api.retrievals)


def test_invalid_model_or_chunk_fails_before_writes(tmp_path):
    api = FakeApi()
    store = GenerationStore(tmp_path / "state.json")
    identity = contract()
    points = datasets(identity)
    points["review_aspects"][0][2]["embedding_model_fingerprint"] = "wrong"
    with pytest.raises(GenerationError, match="fingerprints mismatch"):
        index_generation(api, store, identity, points, execute_writes=True)
    assert not store.path.exists()
    assert not api.writes
    points = datasets(identity)
    points["reviews"][0][2]["chunk_index"] = 4
    with pytest.raises(GenerationError, match="chunk identity"):
        index_generation(api, store, identity, points, execute_writes=True)


def test_search_cli_reports_missing_active_before_model_load(
    tmp_path, monkeypatch, capsys
):
    from unittest.mock import Mock

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
    from scripts.qdrant import tripadvisor_search

    model = Mock(side_effect=AssertionError("must not load a model"))
    # The CLI delegates model initialization to the shared query service.
    monkeypatch.setattr("travel_intelligence.qdrant.search.MiniLMEmbedder", model)
    monkeypatch.setattr(
        "sys.argv",
        [
            "search",
            "query",
            "--state-file",
            str(tmp_path / "missing.json"),
        ],
    )
    with pytest.raises(SystemExit) as error:
        tripadvisor_search.main()
    assert error.value.code == 2
    assert "no ACTIVE" in capsys.readouterr().err
    model.assert_not_called()


def test_index_cli_rejects_caller_generation_id(monkeypatch):
    from unittest.mock import Mock

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
    from scripts.qdrant import tripadvisor_index

    spark = Mock(side_effect=AssertionError("must not create Spark"))
    monkeypatch.setattr(tripadvisor_index, "build_spark", spark)
    monkeypatch.setattr(
        "sys.argv",
        [
            "index",
            "--silver-build-id",
            "build",
            "--review-snapshot",
            "11",
            "--review-sentiment-snapshot",
            "22",
            "--review-aspect-sentiment-snapshot",
            "33",
            "--index-generation",
            "arbitrary",
        ],
    )
    with pytest.raises(SystemExit) as error:
        tripadvisor_index.main()
    assert error.value.code == 2
    spark.assert_not_called()


def test_verification_failure_is_persisted_and_blocks_activation(tmp_path):
    class DroppingApi(FakeApi):
        def upsert_points(self, name, points):
            super().upsert_points(name, points)
            if name == "aspects":
                self.data[name].clear()

    store = GenerationStore(tmp_path / "state.json")
    with pytest.raises(GenerationError, match="missing=1"):
        run(DroppingApi(), store, activate=True)
    state = GenerationStore(store.path).load()
    record = state["generations"][generation_id(contract())]
    assert record["status"] == "FAILED"
    assert record["failed_verification"]["missing"] == 1
    assert state["active"] is None


def test_incomplete_expected_chunk_set_is_rejected(tmp_path):
    identity = contract()
    points = datasets(identity)
    points["reviews"][0][2]["chunk_count"] = 2
    with pytest.raises(GenerationError, match="incomplete expected"):
        index_generation(
            FakeApi(),
            GenerationStore(tmp_path / "state.json"),
            identity,
            points,
            execute_writes=True,
        )


def test_real_qdrant_json_confidence_roundtrip_is_not_false_conflict():
    expected = {"confidence": 0.9951508045196533, "review_id": "same"}
    actual = {"confidence": 0.9951508045196532, "review_id": "same"}
    assert payload_matches(actual, expected)
    assert not payload_matches({**actual, "review_id": "different"}, expected)
    assert not payload_matches({**actual, "confidence": 0.99}, expected)
    assert not payload_matches({**actual, "confidence": float("nan")}, expected)


@pytest.mark.parametrize("failed_role", ["reviews", "aspects"])
def test_fail_fast_stops_after_single_failed_upsert_and_persists_failed(
    tmp_path, monkeypatch, failed_role
):
    from travel_intelligence.qdrant.provisioning import QdrantProvisioningError

    class FailingApi(FakeApi):
        def __init__(self):
            super().__init__()
            self.attempts = []

        def upsert_points(self, name, points):
            self.attempts.append(name)
            if name == failed_role:
                raise OSError("fixture upsert failed")
            super().upsert_points(name, points)

    monkeypatch.setattr(
        "travel_intelligence.qdrant.indexing.time.sleep",
        lambda *_: pytest.fail("fail-fast must never sleep/retry"),
    )
    api = FailingApi()
    store = GenerationStore(tmp_path / "state.json")
    identity = contract()
    before = generation_id(identity)
    with pytest.raises(QdrantProvisioningError, match="1 attempts"):
        run(api, store, identity, upsert_retries=0, activate=True)
    assert api.attempts == (
        ["reviews"] if failed_role == "reviews" else ["reviews", "aspects"]
    )
    state = store.load()
    assert state.get("active") is None
    record = state["generations"][before]
    assert record["status"] == "FAILED"
    assert record["failure_type"] == "QdrantProvisioningError"
    assert generation_id(record["identity"]) == before
    if failed_role == "aspects":
        assert record["verification"]["reviews"]["actual"] == 1
        assert "review_aspects" not in record["verification"]


def test_default_generation_upsert_retry_behavior_is_unchanged(tmp_path, monkeypatch):
    from travel_intelligence.qdrant.provisioning import QdrantProvisioningError

    class FailingApi(FakeApi):
        attempts = 0

        def upsert_points(self, name, points):
            self.attempts += 1
            raise OSError("fixture failure")

    api = FailingApi()
    sleeps = []
    monkeypatch.setattr("travel_intelligence.qdrant.indexing.time.sleep", sleeps.append)
    with pytest.raises(QdrantProvisioningError, match="4 attempts"):
        run(api, GenerationStore(tmp_path / "state.json"))
    assert api.attempts == 4 and len(sleeps) == 3


@pytest.mark.parametrize("value", [-1, True, 0.5])
def test_invalid_retry_configuration_fails_before_state_mutation(tmp_path, value):
    store = GenerationStore(tmp_path / "state.json")
    with pytest.raises(GenerationError, match="nonnegative integer"):
        run(FakeApi(), store, upsert_retries=value)
    assert not store.path.exists()


@pytest.mark.parametrize("fail_fast", [False, True])
@pytest.mark.parametrize("writes", [False, True])
def test_cli_retry_flag_forwarding_and_readonly_behavior(
    tmp_path, monkeypatch, capsys, fail_fast, writes
):
    import json
    from unittest.mock import Mock

    from scripts.qdrant import tripadvisor_index as cli

    identity = contract()
    embedding = {
        "model": {"id": "model", "revision": "rev"},
        "vector": identity["vector"],
        "inference": {"max_seq_length": 128},
    }
    config = {"collections": identity["collections"], "indexing": {"batch_size": 256}}
    monkeypatch.setattr(
        cli, "load_provisioning_configs", lambda: (config, embedding, "config-fp")
    )
    monkeypatch.setattr(cli, "local_model_path", lambda *_: tmp_path)
    monkeypatch.setattr(
        cli,
        "local_model_fingerprint",
        lambda *_: identity["embedding_model_fingerprint"],
    )
    spark = Mock()
    monkeypatch.setattr(cli, "build_spark", lambda: spark)
    monkeypatch.setattr(cli, "read_inputs", lambda *_: ([], []))
    embedder = Mock(model_fingerprint=identity["embedding_model_fingerprint"])
    load = Mock(return_value=embedder)
    monkeypatch.setattr(cli, "MiniLMEmbedder", load)
    monkeypatch.setattr(cli, "build_review_points", lambda *_args, **kw: [])
    monkeypatch.setattr(cli, "build_aspect_points", lambda *_args, **kw: [])
    client = Mock()
    monkeypatch.setattr(cli, "build_http_client", lambda *_: client)
    provision = Mock()
    monkeypatch.setattr(cli, "provision", provision)
    index = Mock(return_value={"status": "VERIFIED"})
    monkeypatch.setattr(cli, "index_generation", index)
    argv = [
        "index",
        "--silver-manifest=",
        "--silver-build-id=build-1",
        "--review-snapshot=11",
        "--review-sentiment-snapshot=22",
        "--review-aspect-sentiment-snapshot=33",
        f"--state-file={tmp_path / 'state.json'}",
    ]
    if fail_fast:
        argv.append("--fail-fast")
    if writes:
        argv.append("--execute-writes")
    monkeypatch.setattr("sys.argv", argv)
    cli.main()
    result = json.loads(capsys.readouterr().out)
    if writes:
        index.assert_called_once()
        assert index.call_args.kwargs["upsert_retries"] == (0 if fail_fast else 3)
        assert index.call_args.kwargs["activate"] is False
    else:
        index.assert_not_called()
        load.assert_not_called()
        provision.assert_not_called()
        assert result["upsert_retries"] == (0 if fail_fast else 3)
        assert result["index_generation"] == generation_id(identity)
        assert result["published"] is False
    spark.stop.assert_called_once()
