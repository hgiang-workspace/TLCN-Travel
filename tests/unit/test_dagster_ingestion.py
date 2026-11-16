"""Manual Bronze import wrapper; unit fixtures never target production storage."""

import json
from pathlib import Path
from unittest.mock import Mock

import pytest

dg = pytest.importorskip("dagster")
from orchestration.dagster import jobs  # noqa: E402

CONFIG = {
    "source": "tripadvisor",
    "snapshot": "input.json",
    "ingest_date": "2026-01-01",
    "execute_writes": False,
}
FIXTURE = Path(__file__).resolve().parents[1] / "fixtures/tripadvisor_minimal.json"


def input_root(monkeypatch, tmp_path):

    original = jobs.Path
    root = tmp_path / "inputs"
    root.mkdir()
    root.joinpath("input.json").write_text(
        json.dumps(
            [
                {
                    "record_id": "fixture",
                    "source_url": "https://example.test/place",
                    "reviews": [{"text": "test fixture"}],
                }
            ]
        )
    )
    monkeypatch.setattr(
        jobs, "Path", lambda v: root if v == "/opt/dagster/inputs" else original(v)
    )
    return root


def test_default_config_is_nonwriting():
    result = dg.validate_run_config(
        jobs.import_bronze,
        {
            "ops": {
                "bronze_importing": {
                    "config": {k: v for k, v in CONFIG.items() if k != "execute_writes"}
                }
            }
        },
    )
    assert result["ops"]["bronze_importing"]["config"]["execute_writes"] is False
    assert jobs.bronze_importing.retry_policy.max_retries == 0


def test_dry_run_uses_adapter_without_object_store(monkeypatch, tmp_path):
    import minio

    root = input_root(monkeypatch, tmp_path)
    constructor = Mock(side_effect=AssertionError("DRY_RUN must not connect to MinIO"))
    monkeypatch.setattr(minio, "Minio", constructor)
    with dg.build_op_context(config=CONFIG) as context:
        result = jobs.bronze_importing(context)
        assert result["state"] == "DRY_RUN" and result["accepted_records"] == 1
        assert not list(context.get_events())
    assert root.joinpath("input.json").exists()
    constructor.assert_not_called()


@pytest.mark.parametrize(
    "override",
    [
        {"snapshot": "../outside.json"},
        {"snapshot": "/etc/passwd"},
        {"snapshot": "missing.json"},
        {"ingest_date": "bad"},
    ],
)
def test_invalid_inputs_fail_before_storage(monkeypatch, tmp_path, override):
    import minio

    input_root(monkeypatch, tmp_path)
    constructor = Mock()
    monkeypatch.setattr(minio, "Minio", constructor)
    with dg.build_op_context(config={**CONFIG, **override}) as context:
        with pytest.raises(dg.Failure):
            jobs.bronze_importing(context)
    constructor.assert_not_called()


def test_symlink_outside_mount_rejected(monkeypatch, tmp_path):
    root = input_root(monkeypatch, tmp_path)
    outside = tmp_path / "outside.json"
    outside.write_text("[]")
    root.joinpath("link.json").symlink_to(outside)
    with dg.build_op_context(config={**CONFIG, "snapshot": "link.json"}) as context:
        with pytest.raises(dg.Failure, match="input mount"):
            jobs.bronze_importing(context)
