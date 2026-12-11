"""M2.2A registration/configuration only: never execute a Spark write."""

import json
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
dg = pytest.importorskip("dagster", reason="run in existing Dagster environment")

from orchestration.dagster import jobs  # noqa: E402
from orchestration.dagster.definitions import defs  # noqa: E402
from orchestration.dagster.resources import ObservationResource  # noqa: E402

CONFIG = {
    "target_table": "travel.gold_v2.dim_geography",
    "taxonomy": "configs/geography/province_aliases.yaml",
    "effective_at": "2026-11-10T00:00:00Z",
    "execute_writes": False,
    "timeout_seconds": 30,
}
SUMMARY = {
    "table": CONFIG["target_table"],
    "status": "SKIP_IDENTICAL",
    "writes_authorized": False,
}


def test_registration_preserves_existing_jobs_assets_and_policy(monkeypatch):
    tables = (("gold_v2", "dim_geography"), ("silver_v2", "review"))
    monkeypatch.setattr(ObservationResource, "discover_tables", lambda _: tables)
    d = defs()
    dg.Definitions.validate_loadable(d)
    assert {j.name for j in d.jobs} == {
        "observe_current_v2",
        "validate_bronze",
        "plan_gold",
        "plan_tripadvisor_gold",
        "build_dim_geography",
        "build_tripadvisor_gold",
        "index_qdrant",
        "import_bronze",
        "load_multisource_silver_v2",
    }
    keys = [a.key.to_user_string() for a in d.assets]
    assert set(keys) == {
        "iceberg/gold_v2/dim_geography",
        "iceberg/silver_v2/review",
        "bronze_validation",
        "qdrant_generation",
    }
    assert len(keys) == len(set(keys))
    assert not d.schedules and not d.sensors
    assert jobs.build_dim_geography.tags["dagster/max_retries"] == "0"
    assert jobs.geography_building.retry_policy.max_retries == 0


def test_required_config_and_nonwriting_default():
    with pytest.raises(dg.DagsterInvalidConfigError):
        dg.validate_run_config(jobs.build_dim_geography, {})
    config = {
        k: v
        for k, v in CONFIG.items()
        if k not in {"execute_writes", "timeout_seconds"}
    }
    validated = dg.validate_run_config(
        jobs.build_dim_geography, {"ops": {"geography_building": {"config": config}}}
    )
    assert validated["ops"]["geography_building"]["config"]["execute_writes"] is False


@pytest.mark.parametrize("writes", [False, True])
def test_command_uses_actual_cli_without_target_argument(monkeypatch, writes):
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    command = jobs.geography_command({**CONFIG, "execute_writes": writes})
    if not writes:
        assert command == []
        return
    assert command[1].endswith("scripts/gold/build_dim_geography.py")
    assert any(a.startswith("--taxonomy=/") for a in command)
    assert f"--effective-at={CONFIG['effective_at']}" in command
    assert ("--execute-writes" in command) == writes
    assert not any(a.startswith("--target") for a in command)


@pytest.mark.parametrize(
    "override",
    [
        {"target_table": "travel.gold_v2.other"},
        {"target_table": ""},
        {"taxonomy": ""},
        {"taxonomy": "/not-present/taxonomy.yaml"},
        {"effective_at": "2026-11-10T00:00:00"},
        {"effective_at": "invalid"},
    ],
)
def test_invalid_config_fails_before_submission(monkeypatch, override):
    runner = Mock()
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with dg.build_op_context(config={**CONFIG, **override}) as context:
        with pytest.raises(dg.Failure, match="Invalid geography input"):
            jobs.geography_building(context)
    runner.assert_not_called()


def test_dry_run_never_submits_spark_or_materializes(monkeypatch):
    runner = Mock(side_effect=AssertionError("must not submit Spark"))
    submit_lookup = Mock(side_effect=AssertionError("must not require Spark"))
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    monkeypatch.setattr(jobs.shutil, "which", submit_lookup)
    with dg.build_op_context(config=CONFIG) as context:
        summary = jobs.geography_building(context)
        assert summary["status"] == "DRY_RUN"
        assert summary["spark_submitted"] is False
        assert summary["writes_authorized"] is False
        assert not list(context.get_events())
    runner.assert_not_called()
    submit_lookup.assert_not_called()


def test_write_and_preflight_cannot_be_combined(monkeypatch):
    runner = Mock()
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with dg.build_op_context(
        config={**CONFIG, "execute_writes": True, "preflight_only": True}
    ) as context:
        with pytest.raises(dg.Failure, match="Cannot combine"):
            jobs.geography_building(context)
        assert not list(context.get_events())
    runner.assert_not_called()


def test_existing_streamer_retains_geography_json():
    # Disposable Python stdout only, not Spark or the standalone write builder.
    command = [sys.executable, "-c", f"print({json.dumps(SUMMARY)!r})"]
    completed = jobs._run_gold_plan(Mock(), command, 5)
    assert completed.returncode == 0
    assert json.loads(completed.stdout) == SUMMARY


def test_preflight_uses_standalone_readonly_cli(monkeypatch):
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    command = jobs.geography_command({**CONFIG, "preflight_only": True})
    assert command[1].endswith("scripts/gold/build_dim_geography.py")
    assert "--execute-writes" not in command
    assert f"--effective-at={CONFIG['effective_at']}" in command


@pytest.mark.parametrize("status", ["SKIP_IDENTICAL", "SCD2_CHANGE"])
def test_preflight_reuses_native_summary_without_materialization(monkeypatch, status):
    import subprocess

    summary = {**SUMMARY, "status": status, "current_snapshot_id": 20}
    runner = Mock(
        return_value=subprocess.CompletedProcess([], 0, json.dumps(summary), "")
    )
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with dg.build_op_context(config={**CONFIG, "preflight_only": True}) as context:
        result = jobs.geography_building(context)
        assert result["status"] == status
        assert result["current_snapshot_id"] == 20
        assert result["writes_authorized"] is False
        assert not list(context.get_events())
    assert "--execute-writes" not in runner.call_args.args[1]
    runner.assert_called_once()


@pytest.mark.parametrize("snapshot", [None, False, 0])
def test_preflight_rejects_missing_current_snapshot(monkeypatch, snapshot):
    import subprocess

    summary = {**SUMMARY, "current_snapshot_id": snapshot}
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(
        jobs,
        "_run_gold_plan",
        Mock(return_value=subprocess.CompletedProcess([], 0, json.dumps(summary), "")),
    )
    with dg.build_op_context(config={**CONFIG, "preflight_only": True}) as context:
        with pytest.raises(dg.Failure, match="main snapshot"):
            jobs.geography_building(context)


def test_preflight_native_failure_keeps_exit_code_and_diagnostics(monkeypatch):
    import subprocess

    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(
        jobs,
        "_run_gold_plan",
        Mock(return_value=subprocess.CompletedProcess([], 7, "", "invalid taxonomy")),
    )
    with dg.build_op_context(config={**CONFIG, "preflight_only": True}) as context:
        with pytest.raises(dg.Failure) as exc:
            jobs.geography_building(context)
    assert exc.value.metadata["exit_code"].value == 7
    assert exc.value.metadata["diagnostics"].value == "invalid taxonomy"


def test_geography_writer_uses_native_verified_completion(monkeypatch):
    import subprocess

    summary = {
        **SUMMARY,
        "writes_authorized": True,
        "state": "VERIFIED",
        "snapshot_id": 20,
        "spark": {"total_rows": 64, "current_rows": 64, "historical_rows": 0},
        "trino": {"total_rows": 64, "current_rows": 64, "historical_rows": 0},
    }
    runner = Mock(
        return_value=subprocess.CompletedProcess([], 0, json.dumps(summary), "")
    )
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with dg.build_op_context(config={**CONFIG, "execute_writes": True}) as context:
        result = jobs.geography_building(context)
        assert result == summary
        assert not list(context.get_events())
    assert "--execute-writes" in runner.call_args.args[1]
    runner.assert_called_once()
    assert jobs.geography_building.retry_policy.max_retries == 0


def test_geography_writer_does_not_accept_exit_zero_without_verification(monkeypatch):
    import subprocess

    summary = {**SUMMARY, "writes_authorized": True, "state": "PARTIAL"}
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    monkeypatch.setattr(
        jobs,
        "_run_gold_plan",
        Mock(return_value=subprocess.CompletedProcess([], 0, json.dumps(summary), "")),
    )
    with dg.build_op_context(config={**CONFIG, "execute_writes": True}) as context:
        with pytest.raises(dg.Failure, match="inconsistent completion"):
            jobs.geography_building(context)
