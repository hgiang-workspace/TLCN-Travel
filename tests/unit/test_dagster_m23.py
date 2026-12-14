"""M2.3A focused unit tests only; no real Spark or storage operations."""

import json
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

dg = pytest.importorskip("dagster", reason="use the existing Dagster test environment")

from orchestration.dagster import jobs  # noqa: E402
from orchestration.dagster.definitions import defs  # noqa: E402
from orchestration.dagster.resources import ObservationResource  # noqa: E402
from orchestration.dagster.gold_assets import GOLD_SOURCES  # noqa: E402
from orchestration.dagster.silver_assets import ASSET_KEYS  # noqa: E402

KEYS = ["fixture-foody.json", "fixture-tiktok.json", "fixture-vexere.json"]
CONFIG = {"manifest_keys": KEYS, "execute_writes": False, "timeout_seconds": 30}
# Explicit unit stub, not evidence of a validated production input batch.
ASSEMBLY = SimpleNamespace(
    row_counts={"source_record": 3},
    source_record_rows=[
        {"source_id": source, "batch_id": f"fixture-{source}"}
        for source in ("foody", "tiktok", "vexere")
    ],
)


def test_registration_keeps_assets_and_all_jobs(monkeypatch):
    monkeypatch.setattr(
        ObservationResource,
        "discover_tables",
        lambda _: (("silver_v2", "foody_place"), ("gold_v2", "dim_geography")),
    )
    d = defs()
    dg.Definitions.validate_loadable(d)
    assert {j.name for j in d.jobs} == {
        "observe_current_v2",
        "plan_gold",
        "plan_tripadvisor_gold",
        "build_dim_geography",
        "build_tripadvisor_gold",
        "index_qdrant",
        "import_bronze",
        "load_multisource_silver_v2",
        "load_tripadvisor_silver_v2",
        "load_dashboard_silver",
        "load_vexere_silver",
        "build_dashboard_gold",
        "load_region_province",
        "load_destination",
    }
    keys = [
        key.to_user_string()
        for asset in d.assets
        for key in (asset.keys if isinstance(asset, dg.AssetsDefinition) else {asset.key})
    ]
    assert set(keys) == {
        "iceberg/silver_v2/foody_place",
        "iceberg/gold_v2/dim_geography",
        "bronze_ingestion",
        "qdrant_generation",
        "iceberg/gold_v2/region",
        "iceberg/gold_v2/province",
        "iceberg/gold_v2/destination",
    } | {key.to_user_string() for key in ASSET_KEYS.values()} | {
        f"iceberg/gold_v2/{table}" for table in GOLD_SOURCES
    }
    assert len(keys) == len(set(keys))
    assert not d.schedules and not d.sensors
    assert len(jobs.load_multisource_silver_v2.graph.nodes) == 1
    assert jobs.multisource_loading.retry_policy.max_retries == 0
    assert jobs.load_multisource_silver_v2.tags["dagster/max_retries"] == "0"


def test_required_config_and_false_default():
    with pytest.raises(dg.DagsterInvalidConfigError):
        dg.validate_run_config(jobs.load_multisource_silver_v2, {})
    valid = dg.validate_run_config(
        jobs.load_multisource_silver_v2,
        {"ops": {"multisource_loading": {"config": {"manifest_keys": KEYS}}}},
    )
    assert valid["ops"]["multisource_loading"]["config"]["execute_writes"] is False


@pytest.mark.parametrize("keys", [[], ["a"], ["a", "a", "b"], ["a", "b", " "]])
def test_bad_manifest_keys_fail_before_read_or_submit(monkeypatch, keys):
    prepare = Mock()
    runner = Mock()
    monkeypatch.setattr(jobs, "_prepare_multisource", prepare)
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with dg.build_op_context(config={**CONFIG, "manifest_keys": keys}) as context:
        with pytest.raises(dg.Failure, match="three distinct"):
            jobs.multisource_loading(context)
        assert not list(context.get_events())
    prepare.assert_not_called()
    runner.assert_not_called()


def test_dry_run_validates_batches_but_never_submits_spark(monkeypatch):
    prepare = Mock(return_value=ASSEMBLY)
    runner = Mock(side_effect=AssertionError("must not submit Spark"))
    command = Mock(side_effect=AssertionError("must not build a write command"))
    monkeypatch.setattr(jobs, "_prepare_multisource", prepare)
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    monkeypatch.setattr(jobs, "multisource_command", command)
    with dg.build_op_context(config=CONFIG) as context:
        result = jobs.multisource_loading(context)
        assert result["status"] == "DRY_RUN"
        assert result["spark_submitted"] is False
        assert result["writes_authorized"] is False
        assert result["row_counts"] == ASSEMBLY.row_counts
        assert len(result["batches"]) == 3
        assert not list(context.get_events())
    prepare.assert_called_once_with(KEYS)
    runner.assert_not_called()
    command.assert_not_called()


def test_rejected_batch_fails_without_submission(monkeypatch):
    monkeypatch.setattr(
        jobs,
        "_prepare_multisource",
        Mock(side_effect=RuntimeError("approved full Bronze v2 batch set mismatch")),
    )
    runner = Mock()
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    with dg.build_op_context(config=CONFIG) as context:
        with pytest.raises(dg.Failure, match="batch set mismatch"):
            jobs.multisource_loading(context)
        assert not list(context.get_events())
    runner.assert_not_called()


@pytest.mark.parametrize("bad_count", [None, 1])
def test_preflight_reuses_standalone_full_batch_acceptance(monkeypatch, bad_count):
    # Real loader.prepare and acceptance check, with in-memory metadata and a
    # stubbed assembler (no Parquet/storage/Spark). Fixture data is not production.
    from orchestration.dagster import resources
    from scripts.silver import load_multisource_v2 as loader

    manifests = {
        key: json.dumps({"source_id": source, "row_count": count}).encode()
        for key, (source, count) in zip(
            KEYS, loader.EXPECTED_MANIFEST_COUNTS.items(), strict=True
        )
    }
    if bad_count is not None:
        manifests[KEYS[0]] = json.dumps(
            {"source_id": "foody", "row_count": bad_count}
        ).encode()
    monkeypatch.setenv("MINIO_ROOT_USER", "fixture")
    monkeypatch.setenv("MINIO_ROOT_PASSWORD", "fixture")
    monkeypatch.setattr(loader, "Minio", Mock())
    store = Mock(get=lambda key: manifests[key])
    monkeypatch.setattr(resources, "GetOnlyObjectStore", lambda *a: store)
    monkeypatch.setattr(
        loader,
        "pin_bronze_objects",
        lambda store, keys: tuple(
            SimpleNamespace(
                manifest_key=k,
                manifest_sha256="sha256:" + "a" * 64,
                parquet_key=k + ".parquet",
                parquet_sha256="sha256:" + "b" * 64,
            )
            for k in keys
        ),
    )
    assembler = Mock()
    assembler.assemble.return_value = ASSEMBLY
    monkeypatch.setattr(
        loader, "MultiSourceSilverV2BuildAssembler", lambda _: assembler
    )
    spark = Mock(side_effect=AssertionError("no Spark allowed"))
    monkeypatch.setattr(loader, "build_spark", spark)
    if bad_count is None:
        assert jobs._prepare_multisource(KEYS) is ASSEMBLY
        assembler.assemble.assert_called_once()
    else:
        with pytest.raises(RuntimeError, match="batch set mismatch"):
            jobs._prepare_multisource(KEYS)
        assembler.assemble.assert_not_called()
    spark.assert_not_called()


def test_command_construction_only_never_executes(monkeypatch):
    monkeypatch.setattr(jobs.shutil, "which", lambda _: "/fixture/spark-submit")
    command = jobs.multisource_command(KEYS, "/fixture/pins.json", write=True)
    assert command[1].endswith("scripts/silver/load_multisource_v2.py")
    assert command[2:5] == [f"--manifest-key={key}" for key in sorted(KEYS)]
    assert command[-2] == "--expected-pins=/fixture/pins.json"
    assert command[-1] == "--execute-writes"  # Future write command, NOT executed.


def test_streamer_keeps_loader_report_and_failure_code():
    report = {
        "counts": {"fixture": 1},
        "plan": {},
        "writes_authorized": False,
        "state": "PRE_WRITE_FAILED",
    }
    # Disposable Python process, not Spark/loader. Test exit-code preservation.
    result = jobs._run_gold_plan(
        Mock(),
        [sys.executable, "-c", f"print({json.dumps(report)!r}); raise SystemExit(7)"],
        5,
    )
    assert result.returncode == 7
    assert json.loads(result.stdout) == report
