"""Synthetic receipts exercise weather commit gates without Spark or network."""

import hashlib
import json

import pytest

from travel_intelligence.silver.weather import digest
from travel_intelligence.silver.weather_commit import (
    SOURCE_FILES,
    TARGET,
    read_verified_plan,
)


def receipt(tmp_path):
    root = tmp_path / "workspace"
    inputs = {"contract_version": "weather-source-daily-silver-v1"}
    for key, relative in SOURCE_FILES.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        raw = f"fixture bytes: {key}".encode()
        path.write_bytes(raw)
        inputs[key] = hashlib.sha256(raw).hexdigest()
    pins = [{
        "manifest_key": "bronze/_manifests/open_meteo/fixture.json",
        "manifest_sha256": "sha256:" + "a" * 64,
        "parquet_key": "bronze/open_meteo/fixture.parquet",
        "parquet_sha256": "sha256:" + "b" * 64,
    }]
    inputs["bronze_pins"] = pins
    build_id = digest(inputs)
    plan = {
        "mode": "PLAN", "writes_authorized": False, "target": TARGET,
        "silver_build_id": build_id, "build_inputs": inputs, "bronze_pins": pins,
        "spark_schema_verified": True, "ddl_schema_verified": True,
        "ready_for_dashboard": False, "source_point_count": 1,
        "mapped_rows": 2, "bronze_rows": 2, "unique_keys": 2,
        "spark_row_count": 2, "spark_unique_keys": 2,
        "unknown_unit_rows": 2, "unknown_timezone_rows": 2,
    }
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan), encoding="utf-8-sig")
    return root, path, build_id, plan


def test_accepts_verified_receipt_with_powershell_utf8_bom(tmp_path):
    root, path, build_id, plan = receipt(tmp_path)
    actual, receipt_hash = read_verified_plan(path, build_id, root)
    assert actual == plan
    assert receipt_hash == hashlib.sha256(path.read_bytes()).hexdigest()


def test_wrong_expected_build_cannot_authorize_commit(tmp_path):
    root, path, _, _ = receipt(tmp_path)
    with pytest.raises(ValueError, match="build ID differs"):
        read_verified_plan(path, "sha256:" + "0" * 64, root)


def test_changed_mapper_blocks_stale_plan(tmp_path):
    root, path, build_id, _ = receipt(tmp_path)
    (root / SOURCE_FILES["mapper_sha256"]).write_text("changed", encoding="utf-8")
    with pytest.raises(ValueError, match="changed since PLAN"):
        read_verified_plan(path, build_id, root)


def test_count_mismatch_is_rejected_even_with_correct_build_identity(tmp_path):
    root, path, build_id, plan = receipt(tmp_path)
    plan["spark_row_count"] = 1
    path.write_text(json.dumps(plan), encoding="utf-8")
    with pytest.raises(ValueError, match="row reconciliation failed"):
        read_verified_plan(path, build_id, root)


@pytest.mark.parametrize("flag", ["spark_schema_verified", "ddl_schema_verified"])
def test_unverified_schema_cannot_authorize_commit(tmp_path, flag):
    root, path, build_id, plan = receipt(tmp_path)
    plan[flag] = False
    path.write_text(json.dumps(plan), encoding="utf-8")
    with pytest.raises(ValueError, match="verified read-only"):
        read_verified_plan(path, build_id, root)
