"""M2 inventory guards using synthetic manifests; no Spark or catalog calls."""

import copy
import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "conformed_m2_inventory_fixture",
    ROOT / "scripts/gold/plan_conformed_m2.py",
)
cli = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(cli)


def manifest():
    return {
        "version": cli.VERSION,
        "snapshots": {name: "6872609157556404670" for name in cli.KEYS},
        "source_builds": {
            name: "sha256:" + "a" * 64 for name in ("foody", "vexere", "tripadvisor")
        },
        "baseline_rows": {name: 0 for name in cli.KEYS},
    }


def m1_report():
    inputs = {"synthetic": True}
    return {
        "mode": "WRITE",
        "namespace": f"travel.{cli.NAMESPACE}",
        "release_id": cli.fingerprint(inputs),
        "build_inputs": inputs,
        "table_counts": {name: 1 for name in cli.TABLE_BY_NAME},
        "trino_verified": False,
        "table_snapshots": {
            name: {
                "table": f"travel.{cli.NAMESPACE}.{name}",
                "snapshot_id": "6872609157556404670",
                "row_count": 1,
                "spark_snapshot_verified": True,
            }
            for name in cli.TABLE_BY_NAME
        },
    }


def test_all_twelve_sources_are_explicitly_pinned_with_expected_owners():
    value = manifest()
    cli.validate_manifest(value)
    assert len(value["snapshots"]) == 12
    assert cli.source_for("foody_place_observation") == "foody"
    assert cli.source_for("vexere_offer") == "vexere"
    assert cli.source_for("review_aspect_sentiment") == "tripadvisor"
    with pytest.raises(ValueError, match="allowlist"):
        cli.source_for("arbitrary_table")


@pytest.mark.parametrize(
    "bad", [None, True, 6872609157556404670, 6.8726e18, "latest", "0", "01", str(2**63)]
)
def test_snapshot_ids_never_accept_float_coercion_or_latest(bad):
    value = manifest()
    value["snapshots"]["review"] = bad
    with pytest.raises(ValueError, match="64-bit"):
        cli.validate_manifest(value)


def test_manifest_requires_the_complete_table_set_and_nonnegative_baselines():
    value = manifest()
    del value["snapshots"]["review"]
    with pytest.raises(ValueError, match="Incomplete"):
        cli.validate_manifest(value)
    value = manifest()
    value["baseline_rows"]["review"] = -1
    with pytest.raises(ValueError, match="nonnegative"):
        cli.validate_manifest(value)


def test_explicit_empty_input_tables_are_valid_not_replaced_with_other_snapshots():
    assert cli.profile_issues(0, 0, 0, 0) == []
    assert cli.profile_issues(0, 0, 0, 4000) == [
        "ROW_COUNT_DIFFERS_FROM_RECORDED_BASELINE",
    ]


def test_duplicates_null_keys_and_baseline_differences_are_separate_issues():
    assert cli.profile_issues(10, 9, 1, 12) == [
        "DUPLICATE_LOGICAL_KEYS",
        "NULL_LOGICAL_KEY",
        "ROW_COUNT_DIFFERS_FROM_RECORDED_BASELINE",
    ]


def test_m1_saved_report_is_validated_without_manufacturing_trino_evidence():
    report = m1_report()
    before = copy.deepcopy(report)
    cli.validate_m1_report(report)
    assert report == before
    assert report["trino_verified"] is False


def test_m1_ownership_fingerprint_and_table_pins_must_match():
    report = m1_report()
    report["build_inputs"]["synthetic"] = "modified"
    with pytest.raises(ValueError, match="complete acknowledged"):
        cli.validate_m1_report(report)
    report = m1_report()
    report["table_snapshots"]["dim_date"]["table"] = "travel.gold_v2.dim_date"
    with pytest.raises(ValueError, match="Invalid M1 table"):
        cli.validate_m1_report(report)
    report = m1_report()
    report["table_snapshots"]["dim_date"]["row_count"] = 99
    with pytest.raises(ValueError, match="Invalid M1 table"):
        cli.validate_m1_report(report)


def test_inventory_has_no_execute_writes_mode():
    with pytest.raises(SystemExit) as exc:
        cli.main(["--execute-writes"])
    assert exc.value.code == 2


def test_checked_in_manifest_has_no_implicit_discovery():
    value = json.loads(
        (ROOT / "configs/gold/conformed_m2_inputs.json").read_text(
            encoding="utf-8",
        )
    )
    cli.validate_manifest(value)
    assert all(cli.valid_snapshot(pin) for pin in value["snapshots"].values())
