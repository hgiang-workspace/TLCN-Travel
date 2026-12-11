"""Gold wrapper contract tests. Real PLAN verification is recorded separately."""

import json
import subprocess
from unittest.mock import Mock

import pytest

dg = pytest.importorskip("dagster")
from orchestration.dagster import jobs  # noqa: E402

CONFIG = {
    "silver_build_id": "fixture-silver",
    "snapshots": {
        name: i + 1 for i, name in enumerate(sorted(jobs.REQUIRED_SILVER_SNAPSHOTS))
    },
    "mode": "INITIAL",
    "execute_writes": False,
    "timeout_seconds": 30,
}


def report(config):
    return {
        "mode": config["mode"],
        "writes_authorized": False,
        "gold_build_id": jobs.gold_build_id(
            config["snapshots"], config["silver_build_id"]
        ),
        "silver_build_id": config["silver_build_id"],
        "silver_snapshots": config["snapshots"],
        "row_counts": {
            "dim_place": 1,
            "fact_place_overview": 1,
            "fact_place_aspect": 1,
        },
        "payload_hashes": {
            t: "fixture-hash"
            for t in ("dim_place", "fact_place_overview", "fact_place_aspect")
        },
        "target_state": {
            t: {"state": "EMPTY", "snapshot_id": None}
            for t in ("dim_place", "fact_place_overview", "fact_place_aspect")
        },
    }


@pytest.mark.parametrize("mode", ["INITIAL", "RESUME"])
def test_cli_and_native_preflight_result_without_writes(monkeypatch, mode):
    config = {**CONFIG, "mode": mode}
    summary = report(config)
    runner = Mock(
        return_value=subprocess.CompletedProcess([], 0, json.dumps(summary), "")
    )
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with dg.build_op_context(config=config) as context:
        assert jobs.tripadvisor_gold_building(context) == summary
        assert not list(context.get_events())
    args = runner.call_args.args[1]
    assert args[1].endswith("scripts/gold/build_tripadvisor_gold.py")
    assert f"--mode={mode}" in args and "--execute-writes" not in args
    assert len([a for a in args if a.startswith("--snapshot=")]) == 10
    runner.assert_called_once()


def test_initial_write_remains_blocked_before_submission(monkeypatch):
    runner = Mock()
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with dg.build_op_context(
        config={**CONFIG, "mode": "INITIAL", "execute_writes": True}
    ) as c:
        with pytest.raises(dg.Failure, match="INITIAL"):
            jobs.tripadvisor_gold_building(c)
    runner.assert_not_called()


def test_refresh_not_registered_as_runnable_mode():
    with pytest.raises(dg.DagsterInvalidConfigError):
        dg.validate_run_config(
            jobs.build_tripadvisor_gold,
            {
                "ops": {
                    "tripadvisor_gold_building": {
                        "config": {**CONFIG, "mode": "REFRESH"}
                    }
                }
            },
        )
    assert jobs.tripadvisor_gold_building.retry_policy.max_retries == 0
    assert jobs.build_tripadvisor_gold.tags["dagster/max_retries"] == "0"


@pytest.mark.parametrize(
    "field", ["silver_build_id", "silver_snapshots", "gold_build_id"]
)
def test_mismatched_identity_fails_closed(monkeypatch, field):
    summary = report(CONFIG)
    summary[field] = "tampered"
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(
        jobs,
        "_run_gold_plan",
        Mock(return_value=subprocess.CompletedProcess([], 0, json.dumps(summary), "")),
    )
    with dg.build_op_context(config=CONFIG) as c:
        with pytest.raises(dg.Failure, match="binding mismatch"):
            jobs.tripadvisor_gold_building(c)


def test_failure_preserves_native_partial_snapshot_evidence(monkeypatch):
    partial = {"state": "PARTIAL", "snapshot_ids": {"dim_place": 42}}
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(
        jobs,
        "_run_gold_plan",
        Mock(
            return_value=subprocess.CompletedProcess(
                [], 1, json.dumps(partial), "fixture failure"
            )
        ),
    )
    with dg.build_op_context(config=CONFIG) as c:
        with pytest.raises(dg.Failure) as e:
            jobs.tripadvisor_gold_building(c)
    assert e.value.metadata["completion"].value == partial
    assert e.value.metadata["exit_code"].value == 1


def test_shared_streamer_preserves_native_failure_json():
    import sys

    partial = {"state": "PARTIAL", "snapshot_ids": {"dim_place": 42}}
    result = jobs._run_gold_plan(
        Mock(), [sys.executable, "-c", f"print({json.dumps(partial)!r})"], 5
    )
    assert json.loads(result.stdout) == partial


def verified_resume():
    config = {**CONFIG, "mode": "RESUME", "execute_writes": True}
    summary = report(config)
    pins = {table: i + 20 for i, table in enumerate(summary["target_state"])}
    summary.update(
        writes_authorized=True,
        state="VERIFIED",
        snapshot_ids=pins,
        committed_snapshot_ids={},
    )
    summary["target_state"] = {
        t: {"state": "IDENTICAL", "snapshot_id": v} for t, v in pins.items()
    }
    return config, summary


def test_resume_writer_invokes_native_validation_once_and_preserves_ids(monkeypatch):
    config, summary = verified_resume()
    runner = Mock(
        return_value=subprocess.CompletedProcess([], 0, json.dumps(summary), "")
    )
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with dg.build_op_context(config=config) as c:
        assert jobs.tripadvisor_gold_building(c) == summary
        assert not list(c.get_events())
    args = runner.call_args.args[1]
    assert "--mode=RESUME" in args and "--execute-writes" in args
    assert all(f"--snapshot={k}={v}" in args for k, v in config["snapshots"].items())
    runner.assert_called_once()


@pytest.mark.parametrize(
    "state", ["PARTIAL", "COMMIT_UNKNOWN", "UNVERIFIED", "PRE_WRITE_FAILED"]
)
@pytest.mark.parametrize("exit_code", [0, 1])
def test_native_failure_states_never_become_verified(monkeypatch, state, exit_code):
    config, summary = verified_resume()
    summary.update(
        state=state,
        verification_state="UNVERIFIED",
        committed_snapshot_ids={"dim_place": 20},
    )
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(
        jobs,
        "_run_gold_plan",
        Mock(
            return_value=subprocess.CompletedProcess(
                [], exit_code, json.dumps(summary), "diagnostic"
            )
        ),
    )
    with dg.build_op_context(config=config) as c:
        with pytest.raises(dg.Failure) as e:
            jobs.tripadvisor_gold_building(c)
    assert e.value.metadata["completion"].value == summary


@pytest.mark.parametrize(
    "field",
    ["snapshot_ids", "silver_snapshots", "committed_snapshot_ids", "payload_hashes"],
)
def test_invalid_success_report_preserves_native_evidence(monkeypatch, field):
    config, summary = verified_resume()
    summary[field] = {"unexpected": 999}
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(
        jobs,
        "_run_gold_plan",
        Mock(return_value=subprocess.CompletedProcess([], 0, json.dumps(summary), "")),
    )
    with dg.build_op_context(config=config) as c:
        with pytest.raises(dg.Failure) as e:
            jobs.tripadvisor_gold_building(c)
    assert e.value.metadata["completion"].value == summary
    assert e.value.metadata["verification_state"].value == "UNVERIFIED"


def test_timeout_reports_unknown_commit_without_invented_ids(monkeypatch):
    config, _ = verified_resume()
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(
        jobs, "_run_gold_plan", Mock(side_effect=subprocess.TimeoutExpired([], 30))
    )
    with dg.build_op_context(config=config) as c:
        with pytest.raises(dg.Failure) as e:
            jobs.tripadvisor_gold_building(c)
    assert e.value.metadata["completion"].value == {
        "state": "COMMIT_UNKNOWN",
        "snapshot_ids": None,
    }


def test_zero_exit_without_native_report_is_unknown_not_success(monkeypatch):
    config, _ = verified_resume()
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(
        jobs,
        "_run_gold_plan",
        Mock(return_value=subprocess.CompletedProcess([], 0, "", "lost report")),
    )
    with dg.build_op_context(config=config) as context:
        with pytest.raises(dg.Failure) as error:
            jobs.tripadvisor_gold_building(context)
    assert error.value.metadata["state"].value == "COMMIT_UNKNOWN"
    assert error.value.metadata["reports"].value == []
