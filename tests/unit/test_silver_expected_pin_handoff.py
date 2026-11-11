"""Pure result-binding and CLI tests; runtime verification uses real services."""

import json
import subprocess
from types import SimpleNamespace

import pytest

dg = pytest.importorskip("dagster")
from orchestration.dagster import jobs  # noqa: E402
from travel_intelligence.ingestion.bronze_read import BronzeObjectPin  # noqa: E402


def evidence():
    assembly = SimpleNamespace(
        build_id="fixture",
        row_counts={"foody_place": 1},
        payload_hashes={"foody_place": "fixture-hash"},
    )
    pins = (
        BronzeObjectPin(
            "fixture.json",
            "sha256:" + "a" * 64,
            "fixture.parquet",
            "sha256:" + "b" * 64,
        ),
    )
    report = {
        "build_id": assembly.build_id,
        "counts": assembly.row_counts,
        "payload_hashes": assembly.payload_hashes,
        "bronze_pins": [vars(p) for p in pins],
        "plan": {"foody_place": {"state": "SKIP_IDENTICAL", "missing": 0}},
        "writes_authorized": False,
        "state": "READ_ONLY_PREFLIGHT",
        "preflight_verification": "EXISTING_DATA_VERIFIED",
        "snapshot_ids": {"foody_place": 123},
        "spark": {
            "foody_place": {
                "snapshot_id": 123,
                "candidate_rows": 1,
                "payload_hash": "fixture-hash",
                "total_rows": 1,
            }
        },
        "trino": {"foody_place": {"snapshot_id": 123, "rows": 1}},
    }
    return assembly, pins, report


def test_readonly_completion_binds_inputs_and_verification():
    assembly, pins, report = evidence()
    result = subprocess.CompletedProcess([], 0, json.dumps(report), "")

    @dg.op
    def validate(context):
        return jobs._multisource_completion(
            context, result, assembly, pins, write=False
        )

    with dg.build_op_context() as context:
        assert validate(context)["state"] == "READ_ONLY_PREFLIGHT"
        assert not list(context.get_events())


@pytest.mark.parametrize(
    "field", ["bronze_pins", "build_id", "payload_hashes", "snapshot_ids", "spark"]
)
def test_mismatching_report_fails_closed(field):
    assembly, pins, report = evidence()
    report[field] = (
        [] if field == "bronze_pins" else {} if field != "build_id" else "changed"
    )
    with dg.build_op_context() as context:
        with pytest.raises(dg.Failure):
            jobs._multisource_completion(
                context,
                subprocess.CompletedProcess([], 0, json.dumps(report), ""),
                assembly,
                pins,
                write=False,
            )
        assert not list(context.get_events())


@pytest.mark.parametrize("state", ["PARTIAL", "COMMIT_UNKNOWN"])
@pytest.mark.parametrize("exit_code", [0, 1])
def test_failure_retains_native_snapshot_report(state, exit_code):
    assembly, pins, report = evidence()
    report.update(
        state=state,
        writes_authorized=True,
        snapshot_ids={"foody_place": 123},
        committed_snapshot_ids={"foody_place": 123},
        verification_state="UNVERIFIED",
    )
    with dg.build_op_context() as context:
        with pytest.raises(dg.Failure) as err:
            jobs._multisource_completion(
                context,
                subprocess.CompletedProcess(
                    [], exit_code, json.dumps(report), "diagnostic"
                ),
                assembly,
                pins,
                write=True,
            )
        assert err.value.metadata["completion"].value["state"] == state
        assert err.value.metadata["completion"].value["committed_snapshot_ids"] == {
            "foody_place": 123
        }
        assert not list(context.get_events())


def test_explicit_expected_pins_are_supported_run_inputs():
    _, pins, _ = evidence()
    expected = [
        {
            **vars(pins[0]),
            "manifest_key": f"fixture-{i}.json",
            "parquet_key": f"fixture-{i}.parquet",
        }
        for i in range(3)
    ]
    data = dg.validate_run_config(
        jobs.load_multisource_silver_v2,
        {
            "ops": {
                "multisource_loading": {
                    "config": {
                        "manifest_keys": [p["manifest_key"] for p in expected],
                        "expected_pins": expected,
                        "preflight_only": True,
                        "execute_writes": False,
                    }
                }
            }
        },
    )
    assert data["ops"]["multisource_loading"]["config"]["expected_pins"] == expected


@pytest.mark.parametrize("state", ["SKIP_IDENTICAL", "APPEND_MISSING"])
def test_write_wrapper_passes_frozen_pins_and_validates_same_run(monkeypatch, state):
    # Unit-only subprocess fixture; not evidence of a real production write.
    from pathlib import Path

    assembly, pins, report = evidence()
    pins = tuple(
        BronzeObjectPin(
            f"fixture-{i}.json",
            pins[0].manifest_sha256,
            f"fixture-{i}.parquet",
            pins[0].parquet_sha256,
        )
        for i in range(3)
    )
    report.update(
        state="COMMITTED_VERIFIED",
        writes_authorized=True,
        protected_snapshots_unchanged=True,
        bronze_pins=[vars(p) for p in pins],
        plan={
            "foody_place": {"state": state, "missing": int(state != "SKIP_IDENTICAL")}
        },
    )
    calls = []

    def assemble(keys, expected):
        assert tuple(expected) == pins
        assert set(keys) == {p.manifest_key for p in pins}
        return assembly, pins

    def submit(context, command, timeout):
        pin_arg = next(v for v in command if v.startswith("--expected-pins="))
        path = Path(pin_arg.split("=", 1)[1])
        assert json.loads(path.read_text()) == [vars(p) for p in pins]
        assert "--execute-writes" in command
        calls.append(path)
        return subprocess.CompletedProcess(command, 0, json.dumps(report), "")

    monkeypatch.setattr(jobs, "_multisource_inputs", assemble)
    monkeypatch.setattr(jobs, "_run_gold_plan", submit)
    result = jobs.load_multisource_silver_v2.execute_in_process(
        run_config={
            "ops": {
                "multisource_loading": {
                    "config": {
                        "manifest_keys": [p.manifest_key for p in pins],
                        "expected_pins": [vars(p) for p in pins],
                        "execute_writes": True,
                    }
                }
            }
        }
    )
    assert result.success
    assert (
        result.output_for_node("multisource_loading")["state"] == "COMMITTED_VERIFIED"
    )
    assert len(calls) == 1 and not calls[0].exists()
    assert not any(
        e.event_type_value == "ASSET_MATERIALIZATION" for e in result.all_events
    )
    assert jobs.multisource_loading.retry_policy.max_retries == 0
