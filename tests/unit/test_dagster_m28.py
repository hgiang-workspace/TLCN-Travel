"""Qdrant orchestration safety, no embedding/model download/vector mutations."""

import json
import subprocess
from unittest.mock import Mock

import pytest

dg = pytest.importorskip("dagster")
from orchestration.dagster import jobs  # noqa: E402

CONFIG = {
    "silver_build_id": "fixture",
    "snapshots": {"review": 1, "review_sentiment": 2, "review_aspect_sentiment": 3},
    "execute_writes": False,
}
NATIVE = {
    "published": False,
    "silver_build_id": "fixture",
    "snapshots": CONFIG["snapshots"],
    "index_generation": "fixture-generation",
    "identity": {"fixture": "identity"},
}


def invoke(config, observed):
    return dg.build_op_context(
        config=config, resources={"observer": Mock(qdrant=lambda: observed)}
    )


def test_preflight_calls_native_without_write_or_activation(monkeypatch):
    observed = {
        "outcome": "PASS",
        "generation": NATIVE["index_generation"],
        "identity": NATIVE["identity"],
    }
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    runner = Mock(
        return_value=subprocess.CompletedProcess([], 0, json.dumps(NATIVE), "")
    )
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with invoke(CONFIG, observed) as context:
        result = jobs.qdrant_index_preflight(context)
        assert result["writes_authorized"] is False
        assert not list(context.get_events())
    command = runner.call_args.args[1]
    assert command[1].endswith("scripts/qdrant/tripadvisor_index.py")
    assert "--execute-writes" not in command and "--activate" not in command
    assert "--silver-manifest=" in command
    assert "--review-snapshot=1" in command
    assert jobs.qdrant_index_preflight.retry_policy.max_retries == 0


def test_writes_block_before_any_prerequisite_or_subprocess(monkeypatch):
    runner = Mock()
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with invoke({**CONFIG, "execute_writes": True}, {}) as context:
        with pytest.raises(dg.Failure, match="writer deployment"):
            jobs.qdrant_index_preflight(context)
    runner.assert_not_called()


@pytest.mark.parametrize(
    "override",
    [
        {"silver_build_id": ""},
        {
            "snapshots": {
                "review": 0,
                "review_sentiment": 2,
                "review_aspect_sentiment": 3,
            }
        },
        {"silver_manifest": "fixture.json"},
    ],
)
def test_invalid_inputs_fail_without_submit(monkeypatch, override):
    runner = Mock()
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with invoke({**CONFIG, **override}, {}) as context:
        with pytest.raises(dg.Failure):
            jobs.qdrant_index_preflight(context)
    runner.assert_not_called()


def test_unknown_model_state_fails_before_spark(monkeypatch):
    runner = Mock()
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with invoke(CONFIG, {"outcome": "UNKNOWN"}) as context:
        with pytest.raises(dg.Failure, match="prerequisite UNKNOWN"):
            jobs.qdrant_index_preflight(context)
    runner.assert_not_called()


def test_generation_mismatch_fails_closed(monkeypatch):
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(
        jobs,
        "_run_gold_plan",
        Mock(return_value=subprocess.CompletedProcess([], 0, json.dumps(NATIVE), "")),
    )
    with invoke(
        CONFIG,
        {"outcome": "PASS", "generation": "other", "identity": NATIVE["identity"]},
    ) as c:
        with pytest.raises(dg.Failure, match="generation mismatch"):
            jobs.qdrant_index_preflight(c)


def test_omitted_input_ids_resolve_catalog_once(monkeypatch):
    observed = {
        "outcome": "PASS",
        "generation": NATIVE["index_generation"],
        "identity": NATIVE["identity"],
    }
    resolve = Mock(
        return_value={"silver_build_id": "fixture", "snapshots": CONFIG["snapshots"]}
    )
    monkeypatch.setattr(jobs, "resolve_gold_config", resolve)
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    runner = Mock(
        return_value=subprocess.CompletedProcess([], 0, json.dumps(NATIVE), "")
    )
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with invoke({}, observed) as context:
        assert jobs.qdrant_index_preflight(context)["writes_authorized"] is False
    resolve.assert_called_once_with({})
    assert "--fail-fast" in runner.call_args.args[1]
