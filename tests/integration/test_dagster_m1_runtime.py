"""Manual opt-in tests write Dagster metadata only, never lakehouse/Qdrant data.

Run only after metadata DDL is approved and services have been deployed.
"""

import json
import os
import time
from urllib.request import Request, urlopen

import pytest


@pytest.fixture(scope="module")
def graphql():
    endpoint = os.getenv("DAGSTER_M1_TEST_URL")
    if not endpoint:
        pytest.skip("set DAGSTER_M1_TEST_URL after approved metadata initialization")

    def query(document, variables=None):
        request = Request(
            endpoint.rstrip("/") + "/graphql",
            method="POST",
            data=json.dumps({"query": document, "variables": variables or {}}).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urlopen(request, timeout=30) as response:
            payload = json.loads(response.read())
        assert not payload.get("errors"), payload.get("errors")
        return payload["data"]

    return query


def launch(graphql, config=None, job_name="observe_current_v2"):
    data = graphql(
        """mutation($params: ExecutionParams!){
      launchRun(executionParams:$params){__typename
      ... on LaunchRunSuccess {run {runId}}
      ... on PythonError {message}
      ... on RunConfigValidationInvalid {errors {message}}
      }}""",
        {
            "params": {
                "selector": {
                    "repositoryLocationName": "tlcn_m1_observe",
                    "repositoryName": "__repository__",
                    "jobName": job_name,
                },
                "runConfigData": config or {},
                "mode": "default",
            }
        },
    )["launchRun"]
    assert data["__typename"] == "LaunchRunSuccess", data
    return data["run"]["runId"]


def wait(graphql, run_id, timeout_seconds=120):
    for _ in range(timeout_seconds):
        run = graphql(
            """query($id:ID!){runOrError(runId:$id){__typename
            ... on Run {runId status startTime endTime}}}""",
            {"id": run_id},
        )["runOrError"]
        if run.get("status") in {"SUCCESS", "FAILURE", "CANCELED"}:
            return run
        time.sleep(1)
    raise AssertionError("manual observation did not terminate within 120 seconds")


def test_manual_queue_serializes_two_read_only_runs(graphql):
    first = launch(graphql)
    second = launch(graphql)
    runs = [wait(graphql, first), wait(graphql, second)]
    assert all(run["status"] == "SUCCESS" for run in runs), runs
    ordered = sorted(runs, key=lambda run: run["startTime"])
    assert ordered[0]["endTime"] <= ordered[1]["startTime"], ordered
    print("PERSISTENCE_RUN_IDS", first, second)


def test_failure_stops_without_automatic_retry(graphql):
    failed = launch(
        graphql,
        {
            "resources": {
                "observer": {
                    "config": {
                        "bronze_pins_path": "/opt/dagster/inputs/invalid-pins.json",
                    }
                }
            }
        },
    )
    assert wait(graphql, failed)["status"] == "FAILURE"
    time.sleep(10)
    data = graphql("""{runsOrError(limit:100){... on Runs {results {
        runId tags {key value}}}}}""")["runsOrError"]["results"]
    assert not any(
        tag["key"] == "dagster/parent_run_id" and tag["value"] == failed
        for run in data
        for tag in run["tags"]
    )


def test_previously_recorded_run_survives_restart(graphql):
    run_id = os.getenv("DAGSTER_M1_PERSISTENCE_RUN_ID")
    if not run_id:
        pytest.skip("set saved run ID after separately restarting Dagster services")
    assert wait(graphql, run_id)["status"] == "SUCCESS"


def test_manual_cancel_read_only_worker(graphql):
    run_id = launch(graphql)
    for _ in range(150):
        run = graphql(
            """query($id:ID!){runOrError(runId:$id){
          ... on Run {status}}}""",
            {"id": run_id},
        )["runOrError"]
        if run["status"] == "STARTED":
            break
        assert run["status"] not in {"SUCCESS", "FAILURE"}, run
        time.sleep(0.2)
    else:
        raise AssertionError("run never started for cancellation check")
    result = graphql(
        """mutation($id:String!){terminateRun(
      runId:$id,terminatePolicy:SAFE_TERMINATE){__typename
      ... on TerminateRunSuccess {run {runId status}}}}""",
        {"id": run_id},
    )["terminateRun"]
    assert result["__typename"] == "TerminateRunSuccess", result
    assert wait(graphql, run_id)["status"] == "CANCELED"
    print("CANCELED_READ_ONLY_RUN", run_id)


def test_table_assets_are_individually_visible_with_verified_lineage(graphql):
    nodes = graphql("""{assetNodes {assetKey {path} dependencyKeys {path}
        metadataEntries {label}}}""")["assetNodes"]
    keys = [tuple(n["assetKey"]["path"]) for n in nodes]
    tables = [k for k in keys if k[0] == "iceberg"]
    assert len(keys) == len(set(keys))
    assert {k[1] for k in tables} == {"silver_v2", "gold_v2"}
    assert all(len(k) == 3 for k in tables)
    assert ("bronze_validation",) in keys and ("qdrant_generation",) in keys
    assert not any(k in keys for k in [("gold_v2",), ("tripadvisor_silver_v2",)])
    for node in nodes:
        if node["assetKey"]["path"][0] == "iceberg":
            assert {"catalog", "schema", "table_name"} <= {
                m["label"] for m in node["metadataEntries"]
            }
    graph = {
        tuple(n["assetKey"]["path"]): {tuple(d["path"]) for d in n["dependencyKeys"]}
        for n in nodes
    }
    assert graph[("iceberg", "gold_v2", "dim_geography")] == set()
    assert graph[("qdrant_generation",)] == {
        ("iceberg", "silver_v2", t)
        for t in ("review", "review_sentiment", "review_aspect_sentiment")
    }


def test_m21_jobs_visible_and_missing_config_rejected(graphql):
    repos = graphql("""{repositoriesOrError { ... on RepositoryConnection {
        nodes {pipelines {name}}}}}""")["repositoriesOrError"]["nodes"]
    names = {p["name"] for r in repos for p in r["pipelines"]}
    assert {"observe_current_v2", "validate_bronze", "plan_gold"} <= names
    for job in ("validate_bronze", "plan_gold"):
        result = graphql(
            """query($s:PipelineSelector!){isPipelineConfigValid(
            pipeline:$s,mode:"default",runConfigData:{}){__typename}}""",
            {
                "s": {
                    "repositoryLocationName": "tlcn_m1_observe",
                    "repositoryName": "__repository__",
                    "pipelineName": job,
                }
            },
        )
        assert (
            result["isPipelineConfigValid"]["__typename"]
            == "RunConfigValidationInvalid"
        )


def test_m21_real_bronze_validation_and_bad_hash(graphql):
    import copy
    from pathlib import Path

    path = os.getenv("DAGSTER_M21_BRONZE_CONFIG")
    if not path:
        pytest.skip("explicit real Bronze validation Run Config required")
    config = json.loads(Path(path).read_text())
    valid_id = launch(graphql, config, "validate_bronze")
    assert wait(graphql, valid_id)["status"] == "SUCCESS"
    invalid = copy.deepcopy(config)
    invalid["ops"]["bronze_validation"]["config"]["pins"][0]["parquet_sha256"] = (
        "sha256:" + "0" * 64
    )
    invalid_id = launch(graphql, invalid, "validate_bronze")
    assert wait(graphql, invalid_id)["status"] == "FAILURE"
    print("M21_BRONZE_RUNS", valid_id, invalid_id)


def test_m21_gold_invalid_snapshot_values_fail_without_spark(graphql):
    from travel_intelligence.gold.tripadvisor_mvp import REQUIRED_SILVER_SNAPSHOTS

    # Deliberately invalid test inputs, never represented as production pins.
    config = {
        "ops": {
            "gold_planning": {
                "config": {
                    "silver_build_id": "invalid-input-test",
                    "snapshots": {t: 0 for t in REQUIRED_SILVER_SNAPSHOTS},
                    "mode": "PLAN",
                }
            }
        }
    }
    run_id = launch(graphql, config, "plan_gold")
    assert wait(graphql, run_id)["status"] == "FAILURE"
    print("M21_GOLD_INVALID_RUN", run_id)


def test_m21_real_gold_plan(graphql):
    from pathlib import Path

    path = os.getenv("DAGSTER_M21_GOLD_CONFIG")
    if not path:
        pytest.skip("explicit authoritative Gold PLAN inputs required")
    config = json.loads(Path(path).read_text())
    assert config["ops"]["gold_planning"]["config"].get("mode", "PLAN") == "PLAN"
    run_id = launch(graphql, config, "plan_gold")
    print("M21_GOLD_PLAN_RUN", run_id, flush=True)
    assert wait(graphql, run_id, timeout_seconds=900)["status"] == "SUCCESS"


def test_m21_running_spark_plan_cancellation(graphql):
    from pathlib import Path

    config_path = os.getenv("DAGSTER_M21_GOLD_CONFIG")
    master_url = os.getenv("DAGSTER_M21_SPARK_MASTER_STATUS_URL")
    if not config_path or not master_url:
        pytest.skip("explicit Gold inputs and existing Spark status URL required")

    def applications():
        with urlopen(master_url, timeout=10) as response:
            return {a["id"] for a in json.load(response)["activeapps"]}

    before = applications()
    run_id = launch(graphql, json.loads(Path(config_path).read_text()), "plan_gold")
    for _ in range(120):
        created = applications() - before
        if created:
            break
        time.sleep(0.5)
    else:
        raise AssertionError("Gold PLAN never registered on existing Spark master")
    result = graphql(
        """mutation($id:String!){terminateRun(runId:$id,
        terminatePolicy:SAFE_TERMINATE){__typename}}""",
        {"id": run_id},
    )
    assert result["terminateRun"]["__typename"] == "TerminateRunSuccess"
    assert wait(graphql, run_id)["status"] == "CANCELED"
    for _ in range(60):
        if not (applications() & created):
            break
        time.sleep(0.5)
    else:
        raise AssertionError("canceled Spark application remained active")
    print("M21_SPARK_CANCELED", run_id, "APPLICATIONS", sorted(created))
