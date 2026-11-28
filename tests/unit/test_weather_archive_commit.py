"""Native weather commit guards using local synthetic plans, never Spark/MinIO."""

import ast
import hashlib
import json
from pathlib import Path

import pytest

from travel_intelligence.silver.weather import digest
from travel_intelligence.silver.weather_archive_commit import (
    SOURCE_FILES,
    TARGET,
    read_verified_plan,
)


def fixture_plan(tmp_path):
    root = tmp_path / "workspace"
    inputs = {
        "contract_version": "weather-api-daily-silver-v1",
        "coordinate_basis": "requested_source_point",
    }
    for key, relative in SOURCE_FILES.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        raw = f"fixture bytes {key}".encode("utf-8")
        path.write_bytes(raw)
        inputs[key] = hashlib.sha256(raw).hexdigest()
    pins = [{
        "manifest_key": "bronze/_manifests/open_meteo/fixture_api.json",
        "manifest_sha256": "sha256:" + "a" * 64,
        "parquet_key": "bronze/open_meteo/daily_weather_api_v1/fixture.parquet",
        "parquet_sha256": "sha256:" + "b" * 64,
    }]
    inputs["bronze_pins"] = pins
    plan = {
        "mode": "PLAN", "writes_authorized": False, "target": TARGET,
        "silver_build_id": digest(inputs), "build_inputs": inputs,
        "bronze_pins": pins, "mapped_rows": 2, "bronze_rows": 2,
        "unique_keys": 2, "spark_row_count": 2, "spark_unique_keys": 2,
        "source_point_count": 1, "first_date": "2020-01-01",
        "last_date": "2020-01-02", "unknown_unit_rows": 0,
        "unknown_timezone_rows": 0, "coordinate_basis": "requested_source_point",
        "returned_grid_coordinates_preserved_in": "pinned_bronze_payload",
        "geography_mapping_applied": False, "ready_for_dashboard": False,
        "spark_schema_verified": True, "ddl_schema_verified": True,
    }
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan), encoding="utf-8-sig")
    return root, path, plan


def save(path, plan):
    path.write_text(json.dumps(plan), encoding="utf-8-sig")


def test_verifier_pins_match_the_existing_planner_without_importing_spark():
    root = Path(__file__).resolve().parents[2]
    tree = ast.parse((root / SOURCE_FILES["planner_sha256"]).read_text("utf-8"))
    definitions = [
        node for node in tree.body if isinstance(node, ast.Assign)
        and any(
            isinstance(t, ast.Name) and t.id == "SOURCE_FILES" for t in node.targets
        )
    ]
    assert len(definitions) == 1
    assert ast.literal_eval(definitions[0].value) == SOURCE_FILES


def test_accepts_matching_native_plan_with_powershell_bom(tmp_path):
    root, path, plan = fixture_plan(tmp_path)
    actual, report_hash = read_verified_plan(path, plan["silver_build_id"], root)
    assert actual == plan
    assert report_hash == hashlib.sha256(path.read_bytes()).hexdigest()


def test_wrong_expected_build_blocks_commit(tmp_path):
    root, path, _ = fixture_plan(tmp_path)
    with pytest.raises(ValueError, match="build ID differs"):
        read_verified_plan(path, "sha256:" + "0" * 64, root)


@pytest.mark.parametrize("key", list(SOURCE_FILES))
def test_changes_to_any_pinned_source_or_ddl_block_stale_plan(tmp_path, key):
    root, path, plan = fixture_plan(tmp_path)
    (root / SOURCE_FILES[key]).write_bytes(b"changed since PLAN")
    with pytest.raises(ValueError, match="changed since PLAN"):
        read_verified_plan(path, plan["silver_build_id"], root)


@pytest.mark.parametrize("key", ["spark_schema_verified", "ddl_schema_verified"])
def test_missing_schema_verification_blocks_commit(tmp_path, key):
    root, path, plan = fixture_plan(tmp_path)
    plan[key] = False
    save(path, plan)
    with pytest.raises(ValueError, match="verified read-only"):
        read_verified_plan(path, plan["silver_build_id"], root)


@pytest.mark.parametrize("key", ["unknown_unit_rows", "unknown_timezone_rows"])
def test_unknown_metadata_cannot_be_reclassified_as_verified(tmp_path, key):
    root, path, plan = fixture_plan(tmp_path)
    plan[key] = 1
    save(path, plan)
    with pytest.raises(ValueError, match="metadata is unverified"):
        read_verified_plan(path, plan["silver_build_id"], root)


def test_old_csv_contract_is_rejected_even_with_recomputed_build_id(tmp_path):
    root, path, plan = fixture_plan(tmp_path)
    plan["build_inputs"]["contract_version"] = "weather-source-daily-silver-v1"
    plan["silver_build_id"] = digest(plan["build_inputs"])
    save(path, plan)
    with pytest.raises(ValueError, match="PLAN contract"):
        read_verified_plan(path, plan["silver_build_id"], root)


@pytest.mark.parametrize("key", ["bronze_rows", "unique_keys", "spark_row_count"])
def test_count_mismatch_does_not_authorize_write(tmp_path, key):
    root, path, plan = fixture_plan(tmp_path)
    plan[key] = 1
    save(path, plan)
    with pytest.raises(ValueError, match="count mismatch"):
        read_verified_plan(path, plan["silver_build_id"], root)


def test_inconsistent_pin_report_is_rejected(tmp_path):
    root, path, plan = fixture_plan(tmp_path)
    plan["bronze_pins"] = []
    save(path, plan)
    with pytest.raises(ValueError, match="consistent Bronze pin"):
        read_verified_plan(path, plan["silver_build_id"], root)


def test_bad_bronze_hash_format_cannot_authorize_commit(tmp_path):
    root, path, plan = fixture_plan(tmp_path)
    plan["build_inputs"]["bronze_pins"][0]["parquet_sha256"] = "unknown"
    plan["silver_build_id"] = digest(plan["build_inputs"])
    save(path, plan)
    with pytest.raises(ValueError, match="object hash"):
        read_verified_plan(path, plan["silver_build_id"], root)


def test_grid_coordinate_reinterpretation_is_not_accepted(tmp_path):
    root, path, plan = fixture_plan(tmp_path)
    plan["coordinate_basis"] = "returned_grid_point"
    save(path, plan)
    with pytest.raises(ValueError, match="verified read-only"):
        read_verified_plan(path, plan["silver_build_id"], root)
