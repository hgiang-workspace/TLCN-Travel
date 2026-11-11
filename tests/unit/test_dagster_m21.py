"""M2.1 wrappers use real standalone contracts and mocked external dependencies."""

import json
import subprocess
from unittest.mock import Mock

import pytest

dg = pytest.importorskip("dagster", reason="use isolated Dagster requirements")

from orchestration.dagster.jobs import (  # noqa: E402
    bronze_validation,
    gold_plan_command,
    gold_planning,
    plan_gold,
    validate_bronze,
)
from orchestration.dagster.resources import ObservationResource  # noqa: E402
from travel_intelligence.gold.tripadvisor_mvp import REQUIRED_SILVER_SNAPSHOTS  # noqa: E402
from travel_intelligence.ingestion.bronze_read import BronzeObjectPin  # noqa: E402

PINS = [
    {
        "manifest_key": "fixture.json",
        "manifest_sha256": "sha256:" + "a" * 64,
        "parquet_key": "fixture.parquet",
        "parquet_sha256": "sha256:" + "b" * 64,
    }
]
SNAPSHOTS = {t: 1 for t in REQUIRED_SILVER_SNAPSHOTS}


def test_bronze_calls_existing_resource_with_typed_required_pins():
    observer = Mock(spec=ObservationResource)
    observer.validate_bronze.return_value = {"objects_verified": 2, "rows_verified": 3}
    with dg.build_op_context(
        config={"pins": PINS},
        resources={"observer": dg.ResourceDefinition.hardcoded_resource(observer)},
    ) as c:
        assert bronze_validation(c)["rows_verified"] == 3
    observer.validate_bronze.assert_called_once_with((BronzeObjectPin(**PINS[0]),))


def test_bronze_contract_failure_is_sanitized():
    observer = Mock(spec=ObservationResource)
    observer.validate_bronze.side_effect = OSError("secret SQL")
    with dg.build_op_context(
        config={"pins": PINS},
        resources={"observer": dg.ResourceDefinition.hardcoded_resource(observer)},
    ) as c:
        with pytest.raises(dg.Failure, match="OSError") as err:
            bronze_validation(c)
    assert "secret SQL" not in str(err.value)


def test_bronze_real_reader_invocation_and_empty_input(monkeypatch):
    r = ObservationResource()
    with pytest.raises(ValueError, match="at least one"):
        r.validate_bronze(())
    with pytest.raises(ValueError, match="duplicate"):
        r.validate_bronze((BronzeObjectPin(**PINS[0]),) * 2)
    monkeypatch.setenv("MINIO_ROOT_USER", "fixture")
    monkeypatch.setenv("MINIO_ROOT_PASSWORD", "fixture")
    monkeypatch.setattr("orchestration.dagster.resources.Minio", Mock())
    reader = Mock()
    reader.verify.return_value = [1, 2]
    reader.records.return_value = iter([{}, {}, {}])
    monkeypatch.setattr(
        "orchestration.dagster.resources.BronzeSnapshotReader", lambda *a, **kw: reader
    )
    store = Mock()
    store.get.return_value = json.dumps(
        {"batch_id": "fixture-batch", "source_id": "foody", "row_count": 3}
    )
    monkeypatch.setattr(
        "orchestration.dagster.resources.GetOnlyObjectStore", lambda *a: store
    )
    summary = r.validate_bronze((BronzeObjectPin(**PINS[0]),))
    assert summary["rows_verified"] == 3
    reader.verify.assert_called_once()
    reader.records.assert_called_once()


def test_only_plan_schema_and_no_retry():
    for job in (plan_gold, validate_bronze):
        assert job.tags["dagster/max_retries"] == "0"
    for op in (gold_planning, bronze_validation):
        assert op.retry_policy.max_retries == 0
    with pytest.raises(dg.DagsterInvalidConfigError):
        dg.validate_run_config(
            plan_gold,
            {
                "ops": {
                    "gold_planning": {
                        "config": {
                            "silver_build_id": "fixture",
                            "snapshots": SNAPSHOTS,
                            "mode": "INITIAL",
                        }
                    }
                }
            },
        )
    with pytest.raises(dg.DagsterInvalidConfigError):
        dg.validate_run_config(validate_bronze, {})


def test_gold_command_is_fixed_read_only_entrypoint(monkeypatch):
    monkeypatch.setattr(
        "orchestration.dagster.jobs.shutil.which", lambda _: "/fixture/spark-submit"
    )
    command = gold_plan_command(SNAPSHOTS, "fixture;$(bad)")
    assert command[1].endswith("scripts/gold/plan_tripadvisor_gold_mvp.py")
    assert "--silver-build-id=fixture;$(bad)" in command
    assert not any(
        x in command for x in ("--execute-writes", "INITIAL", "RESUME", "REFRESH")
    )
    assert sum(x.startswith("--snapshot=") for x in command) == 10


def test_missing_runtime_and_incomplete_pins_fail_before_process(monkeypatch):
    monkeypatch.setattr("orchestration.dagster.jobs.shutil.which", lambda _: None)
    with pytest.raises(RuntimeError, match="spark-submit unavailable"):
        gold_plan_command(SNAPSHOTS, "fixture")
    with pytest.raises(ValueError, match="exactly ten"):
        gold_plan_command({}, "fixture")


@pytest.mark.parametrize("exit_code", [0, 17])
def test_gold_subprocess_summary_exit_code_and_secret_redaction(monkeypatch, exit_code):
    monkeypatch.setattr(
        "orchestration.dagster.jobs.gold_plan_command", lambda *a: ["fixture"]
    )
    monkeypatch.setenv("ICEBERG_DB_PASSWORD", "test-secret")
    summary = {"row_counts": {"dim_place": 2}, "writes_authorized": False}
    run = Mock(
        return_value=subprocess.CompletedProcess(
            ["fixture"],
            exit_code,
            stdout=json.dumps(summary),
            stderr="error <redacted> <url>",
        )
    )
    monkeypatch.setattr("orchestration.dagster.jobs._run_gold_plan", run)
    with dg.build_op_context(
        config={
            "silver_build_id": "fixture",
            "snapshots": SNAPSHOTS,
            "mode": "PLAN",
            "timeout_seconds": 10,
        }
    ) as c:
        if exit_code:
            with pytest.raises(dg.Failure) as err:
                gold_planning(c)
            assert err.value.metadata["exit_code"].value == 17
            assert "test-secret" not in str(err.value.metadata)
            assert "postgres://" not in str(err.value.metadata)
        else:
            assert gold_planning(c) == summary
    assert run.call_args.args[1] == ["fixture"]
    assert run.call_args.args[2] == 10


@pytest.mark.parametrize(
    "output", ["no JSON", '{"row_counts":{},"writes_authorized":true}']
)
def test_gold_rejects_invalid_or_write_summary(monkeypatch, output):
    monkeypatch.setattr(
        "orchestration.dagster.jobs.gold_plan_command", lambda *a: ["fixture"]
    )
    monkeypatch.setattr(
        "orchestration.dagster.jobs._run_gold_plan",
        Mock(return_value=subprocess.CompletedProcess(["fixture"], 0, output, "")),
    )
    with dg.build_op_context(
        config={
            "silver_build_id": "fixture",
            "snapshots": SNAPSHOTS,
            "mode": "PLAN",
            "timeout_seconds": 10,
        }
    ) as c:
        with pytest.raises(dg.Failure, match="read-only summary"):
            gold_planning(c)


def test_gold_timeout_fails_without_retry(monkeypatch):
    monkeypatch.setattr(
        "orchestration.dagster.jobs.gold_plan_command", lambda *a: ["fixture"]
    )
    run = Mock(side_effect=subprocess.TimeoutExpired(["fixture"], 1))
    monkeypatch.setattr("orchestration.dagster.jobs._run_gold_plan", run)
    with dg.build_op_context(
        config={
            "silver_build_id": "fixture",
            "snapshots": SNAPSHOTS,
            "mode": "PLAN",
            "timeout_seconds": 1,
        }
    ) as c:
        with pytest.raises(dg.Failure, match="timed out"):
            gold_planning(c)
    run.assert_called_once()


def test_empty_build_identity_fails_before_subprocess():
    with pytest.raises(ValueError, match="silver_build_id is required"):
        gold_plan_command(SNAPSHOTS, "")


def test_real_gold_subprocess_streams_and_redacts(monkeypatch):
    import sys

    from orchestration.dagster.jobs import _run_gold_plan

    monkeypatch.setenv("ICEBERG_DB_PASSWORD", "sensitive-fixture")
    context = Mock()
    script = (
        'import sys,json; print("sensitive-fixture", file=sys.stderr); '
        'print(json.dumps({"row_counts":{},"writes_authorized":False}))'
    )
    completed = _run_gold_plan(context, [sys.executable, "-c", script], 5)
    assert completed.returncode == 0
    assert "sensitive-fixture" not in completed.stderr
    assert "<redacted>" in completed.stderr
    assert json.loads(completed.stdout)["writes_authorized"] is False
    assert context.log.info.call_count == 2


def test_real_gold_subprocess_timeout_kills_descendants(tmp_path):
    import os
    import sys
    import time

    from orchestration.dagster.jobs import _run_gold_plan

    pidfile = tmp_path / "child_pid"
    # A real disposable Python process tree, no Spark/data fixture writes.
    script = (
        "import subprocess,sys,time,pathlib; "
        'p=subprocess.Popen([sys.executable,"-c","import time; time.sleep(30)"]); '
        f"pathlib.Path({str(pidfile)!r}).write_text(str(p.pid)); time.sleep(30)"
    )
    with pytest.raises(subprocess.TimeoutExpired):
        _run_gold_plan(Mock(), [sys.executable, "-c", script], 1)
    child = int(pidfile.read_text())
    for _ in range(20):
        try:
            state = open(f"/proc/{child}/stat").read().split()[2]
        except FileNotFoundError:
            break
        if state == "Z":
            break  # terminated, awaiting system parent reaping
        time.sleep(0.05)
    else:
        os.kill(child, 9)
        pytest.fail("child remained running after planner timeout")


def test_real_gold_subprocess_interruption_cleans_process_group():
    import sys

    from orchestration.dagster.jobs import _run_gold_plan

    context = Mock()
    context.log.info.side_effect = KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):
        _run_gold_plan(
            context,
            [
                sys.executable,
                "-u",
                "-c",
                'import time; print("started"); time.sleep(30)',
            ],
            5,
        )
