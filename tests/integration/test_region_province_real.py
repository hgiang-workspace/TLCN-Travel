"""Opt-in real Iceberg/Dagster acceptance on a disposable Compose project only.

Set RUN_REGION_PROVINCE_REAL=1 and
TLCN_REGION_PROVINCE_TEST_PROJECT=tlcn-region-province-test-<unique>, then run:
pytest -s tests/integration/test_region_province_real.py
No reuse-volumes override, production services, or production volumes are used.
"""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def run_probe():
    assert re.fullmatch(
        r"tlcn-region-province-test-[a-z0-9-]+",
        os.environ.get("TLCN_REGION_PROVINCE_TEST_PROJECT", ""),
    ), "Only the disposable region/province Compose environment may run this probe"
    from concurrent.futures import ThreadPoolExecutor
    from datetime import date
    from unittest.mock import patch

    import dagster as dg

    from orchestration.dagster.definitions import defs
    from scripts.gold import load_region_province as loader
    from scripts.setup import iceberg_tables as setup
    from scripts.smoke.spark_iceberg_smoke import build_spark

    names = ("region", "province")
    targets = {name: f"travel.gold_v2.{name}" for name in names}
    ddl = {
        table: value
        for table, value in setup.definitions().items()
        if table in targets.values()
    }
    assert len(ddl) == 2
    spark = build_spark()
    try:
        assert not any(spark.catalog.tableExists(table) for table in targets.values())
        # Exercise the real bootstrap with just the two new DDLs in this empty catalog.
        with patch.object(setup, "definitions", return_value=ddl):
            created = setup.bootstrap(spark, execute=True)
        assert set(created["created_tables"]) == set(targets.values())
        assert all(spark.table(table).count() == 0 for table in targets.values())
    finally:
        spark.stop()

    definitions = defs()
    dg.Definitions.validate_loadable(definitions)
    job = definitions.resolve_job_def("load_region_province")
    runs = []
    contents = []
    for _ in range(2):
        result = job.execute_in_process()
        assert result.success
        metadata = {
            event.asset_key.path[-1]: {
                key: value.value
                for key, value in event.materialization.metadata.items()
            }
            for event in result.get_asset_materialization_events()
        }
        spark = build_spark()
        try:
            state = {
                name: [
                    row.asDict()
                    for row in spark.table(table).orderBy(*loader.KEYS[name]).collect()
                ]
                for name, table in targets.items()
            }
            region_ids = {row["region_id"] for row in state["region"]}
            counts = {
                "regions": len(state["region"]),
                "provinces": len(state["province"]),
                "province_ids": len({row["province_id"] for row in state["province"]}),
                "province_keys": len(
                    {(r["province_id"], r["valid_from"]) for r in state["province"]}
                ),
                "missing_regions": sum(
                    row["region_id"] not in region_ids for row in state["province"]
                ),
            }
            assert counts == dict(
                regions=3,
                provinces=63,
                province_ids=63,
                province_keys=63,
                missing_regions=0,
            )
            snapshots = {
                name: loader.current_snapshot(spark, table)
                for name, table in targets.items()
            }
            assert all(row["valid_to"] is None for row in state["province"])
            contents.append(state)
            runs.append(
                {"counts": counts, "snapshots": snapshots, "metadata": metadata}
            )
        finally:
            spark.stop()
    assert contents[0] == contents[1]
    assert runs[0]["snapshots"] == runs[1]["snapshots"]
    assert all(
        m["rows_updated"] == 0 and m["status"] == "already_present"
        for m in runs[1]["metadata"].values()
    )

    spark = build_spark()
    try:
        provinces, _ = loader.read_input("province")
        snapshot = loader.current_snapshot(spark, targets["province"])
        try:
            loader.merge_rows(
                spark, "province", [dict(provinces[0], region_id="absent")]
            )
        except ValueError as error:
            assert "Missing region_id" in str(error)
        else:
            raise AssertionError("Missing region accepted")
        assert loader.current_snapshot(spark, targets["province"]) == snapshot

        # A previous region commit survives a province failure; the same job recovers.
        from orchestration.dagster import gold_assets

        builder = gold_assets._run_builder
        changed_region = loader.merge_rows(
            spark, "region", [{"region_id": "north", "name": "Bắc thử nghiệm"}]
        )
        assert changed_region["rows_updated"] == 1

        def fail_province(context, script, args, **kwargs):
            if args == ["--table", "province"]:
                raise dg.Failure("Injected province failure after region")
            return builder(context, script, args, **kwargs)

        with patch.object(gold_assets, "_run_builder", side_effect=fail_province):
            failed = job.execute_in_process(raise_on_error=False)
        assert not failed.success
        region_event = failed.get_asset_materialization_events()[0]
        assert region_event.asset_key.path[-1] == "region"
        assert region_event.materialization.metadata["rows_updated"].value == 1
        assert job.execute_in_process().success
        assert loader.current_snapshot(spark, targets["province"]) == snapshot

        row = provinces[0]
        closed = dict(row, valid_to=date(2025, 6, 30))
        assert loader.merge_rows(spark, "province", [closed])["rows_updated"] == 1
        assert loader.merge_rows(spark, "province", [row])["rows_updated"] == 1
        assert loader.merge_rows(spark, "province", [row])["rows_updated"] == 0

        # A second validity version shares the province ID and keeps the old row.
        history = [dict(row, valid_from=date(2025, 7, 1))]
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [
                pool.submit(loader.merge_rows, spark.newSession(), "province", history)
                for _ in range(2)
            ]
            concurrent = [future.result(timeout=180) for future in futures]
        assert sorted(r["status"] for r in concurrent) == ["already_present", "written"]
        spark.catalog.refreshTable(targets["province"])
        assert spark.table(targets["province"]).count() == 64
        assert loader.merge_rows(spark, "province", provinces)["rows_updated"] == 0
        assert spark.table(targets["province"]).count() == 64

        class CommitThenFail:
            def __getattr__(self, name):
                return getattr(spark, name)

            def sql(self, statement):
                result = spark.sql(statement)
                if statement.startswith("MERGE INTO travel.gold_v2.province"):
                    raise RuntimeError("Injected failure after committed MERGE")
                return result

        retry_rows = [dict(row, valid_from=date(2026, 7, 1))]
        try:
            loader.merge_rows(CommitThenFail(), "province", retry_rows)
        except RuntimeError as error:
            assert "after committed MERGE" in str(error)
        else:
            raise AssertionError("Post-commit failure not injected")
        spark.catalog.refreshTable(targets["province"])
        after_failure = loader.current_snapshot(spark, targets["province"])
        retry = loader.merge_rows(spark, "province", retry_rows)
        assert retry["status"] == "already_present"
        assert retry["snapshot_id"] == after_failure
        assert retry["row_count"] == 65
        print(
            "REGION_PROVINCE_ACCEPTANCE="
            + json.dumps(
                {
                    "bootstrap": created,
                    "runs": runs,
                    "identical_contents": True,
                    "identical_snapshots": True,
                    "foreign_key_failure_no_write": True,
                    "partial_job_retry": True,
                    "null_date_updates": True,
                    "history_preserved": True,
                    "concurrent_statuses": [r["status"] for r in concurrent],
                    "post_commit_retry": retry,
                },
                ensure_ascii=False,
                default=str,
            ),
            flush=True,
        )
    finally:
        spark.stop()


def run_merge_probe():
    """Recheck the writer after another Spark session has committed test data."""
    from concurrent.futures import ThreadPoolExecutor
    from datetime import date

    from scripts.gold import load_region_province as loader
    from scripts.smoke.spark_iceberg_smoke import build_spark

    assert re.fullmatch(
        r"tlcn-region-province-test-[a-z0-9-]+",
        os.environ.get("TLCN_REGION_PROVINCE_TEST_PROJECT", ""),
    )
    spark = build_spark()
    target = "travel.gold_v2.province"
    try:
        loader.require_table(spark, "province")
        provinces, _ = loader.read_input("province")
        existing = [row.asDict() for row in spark.table(target).collect()]
        by_key = {(row["province_id"], row["valid_from"]): row for row in existing}
        assert all(by_key[(r["province_id"], r["valid_from"])] == r for r in provinces)
        baseline = len(existing)
        row = provinces[0]
        closed = dict(row, valid_to=date(2025, 6, 30))
        assert loader.merge_rows(spark, "province", [closed])["rows_updated"] == 1
        assert loader.merge_rows(spark, "province", [row])["rows_updated"] == 1
        assert loader.merge_rows(spark, "province", [row])["rows_updated"] == 0
        year = max(2025, max(r["valid_from"].year for r in existing) + 1)
        history = [dict(row, valid_from=date(year, 7, 1))]
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [
                pool.submit(loader.merge_rows, spark.newSession(), "province", history)
                for _ in range(2)
            ]
            concurrent = [future.result(timeout=180) for future in futures]
        assert sorted(r["status"] for r in concurrent) == ["already_present", "written"]
        assert concurrent[0]["snapshot_id"] == concurrent[1]["snapshot_id"]
        spark.catalog.refreshTable(target)
        assert spark.table(target).count() == baseline + 1
        assert loader.merge_rows(spark, "province", provinces)["rows_updated"] == 0
        assert spark.table(target).count() == baseline + 1

        class CommitThenFail:
            def __getattr__(self, name):
                return getattr(spark, name)

            def sql(self, statement):
                result = spark.sql(statement)
                if statement.startswith("MERGE INTO travel.gold_v2.province"):
                    raise RuntimeError("Injected failure after committed MERGE")
                return result

        retry_rows = [dict(row, valid_from=date(year + 1, 7, 1))]
        try:
            loader.merge_rows(CommitThenFail(), "province", retry_rows)
        except RuntimeError as error:
            assert "after committed MERGE" in str(error)
        else:
            raise AssertionError("Post-commit failure not injected")
        spark.catalog.refreshTable(target)
        after_failure = loader.current_snapshot(spark, target)
        retry = loader.merge_rows(spark, "province", retry_rows)
        assert retry["status"] == "already_present"
        assert retry["snapshot_id"] == after_failure
        assert retry["row_count"] == baseline + 2
        assert (
            spark.table(target).select("province_id", "valid_from").distinct().count()
            == baseline + 2
        )
        print(
            "REGION_PROVINCE_MERGE_ACCEPTANCE="
            + json.dumps(
                {
                    "rows_before": baseline,
                    "rows_after": retry["row_count"],
                    "concurrent_statuses": [r["status"] for r in concurrent],
                    "concurrent_snapshot_id": concurrent[0]["snapshot_id"],
                    "null_date_updates": True,
                    "history_preserved": True,
                    "post_commit_retry": retry,
                },
                default=str,
            ),
            flush=True,
        )
    finally:
        spark.stop()


def isolated_probe(probe):
    project = os.environ.get("TLCN_REGION_PROVINCE_TEST_PROJECT", "")
    assert re.fullmatch(r"tlcn-region-province-test-[a-z0-9-]+", project)
    compose = [
        "docker",
        "compose",
        "--env-file",
        str(ROOT / ".env"),
        "--project-name",
        project,
        "-f",
        str(ROOT / "infra/compose/compose.lakehouse.yaml"),
        "-f",
        str(ROOT / "infra/compose/compose.dagster.yaml"),
        "-f",
        str(ROOT / "tests/integration/compose.region-province.yaml"),
    ]
    config = json.loads(
        subprocess.check_output(compose + ["config", "--format", "json"], text=True)
    )
    assert all(
        not v.get("external") and v["name"].startswith(project + "_")
        for v in config["volumes"].values()
    )
    runtime = config["services"]["dagster-code"]
    assert all(m["type"] == "bind" and m.get("read_only") for m in runtime["volumes"])
    assert runtime["environment"]["SPARK_MASTER_URL"] == "local[2]"
    assert runtime["environment"]["TLCN_REGION_PROVINCE_TEST_PROJECT"] == project
    services = ["postgres", "minio"] + (["trino"] if probe == "--probe" else [])
    try:
        subprocess.run(
            compose
            + [
                "up",
                "-d",
                "--wait",
                "--wait-timeout",
                "180",
                *services,
            ],
            check=True,
        )
        result = subprocess.run(
            compose
            + [
                "run",
                "--rm",
                "--no-deps",
                "--entrypoint",
                "/opt/dagster/venv/bin/python",
                "dagster-code",
                "tests/integration/test_region_province_real.py",
                probe,
            ],
            text=True,
            stdout=subprocess.PIPE,
            timeout=1800,
        )
        if result.returncode:
            print(result.stdout)
        assert result.returncode == 0
        line = next(
            line
            for line in result.stdout.splitlines()
            if line.startswith("REGION_PROVINCE_") and "ACCEPTANCE=" in line
        )
        print(line)
    finally:
        # Stop only the disposable services; keep test volumes for inspection.
        subprocess.run(compose + ["stop", *services], check=True)


def test_real_bootstrap_and_two_identical_job_runs():
    import pytest

    if os.getenv("RUN_REGION_PROVINCE_REAL") != "1":
        pytest.skip("explicit disposable Compose project required")
    isolated_probe("--probe")


def test_real_merge_safety_on_existing_test_tables():
    import pytest

    if os.getenv("RUN_REGION_PROVINCE_MERGE_REAL") != "1":
        pytest.skip("explicit populated disposable reference tables required")
    isolated_probe("--merge-probe")


if __name__ == "__main__" and sys.argv[1:] == ["--probe"]:
    run_probe()
elif __name__ == "__main__" and sys.argv[1:] == ["--merge-probe"]:
    run_merge_probe()
