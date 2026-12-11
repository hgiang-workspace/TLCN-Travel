"""Opt-in real Dagster → isolated MinIO fixture imports, never production.

Requires an explicitly prepared disposable Compose project, fresh fixture bucket
and test snapshots mounted as the Dagster input directory. No model/crawler involved.
"""

import json
import os
import re
import subprocess
import time
from pathlib import Path
from urllib.request import Request, urlopen

import pytest

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.skipif(
    os.getenv("RUN_DAGSTER_BRONZE_IMPORT_REAL") != "1",
    reason="explicit disposable project/bucket required",
)


def test_initial_import_and_identical_rerun():
    project = os.environ.get("TLCN_BOOTSTRAP_TEST_PROJECT", "")
    assert re.fullmatch(
        r"tlcn-(?:t2-bootstrap-test|bootstrap-test-[a-z0-9-]+)", project
    )
    extra = Path(os.environ["TLCN_TEST_COMPOSE_OVERRIDE"]).resolve()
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
        str(ROOT / "tests/integration/compose.bootstrap.yaml"),
        "-f",
        str(extra),
    ]

    def command(args, text=None):
        result = subprocess.run(
            compose + args,
            input=text,
            text=True,
            capture_output=True,
            check=True,
            timeout=60,
        )
        return result.stdout

    # Environment and all object accesses resolve within the isolated project.
    probe = """import json,os
from minio import Minio
bucket=os.environ['BRONZE_BUCKET']
assert bucket.startswith('t25-') and bucket.endswith('fixtures'),bucket
client=Minio(os.environ['MINIO_ENDPOINT'],access_key=os.environ['MINIO_ROOT_USER'],secret_key=os.environ['MINIO_ROOT_PASSWORD'],secure=False)
objects={o.object_name:{'etag':o.etag,'size':o.size,
                      'modified':o.last_modified.isoformat()}
         for o in client.list_objects(bucket,recursive=True)}
print(json.dumps({'bucket':bucket,'objects':objects},sort_keys=True))
"""

    def objects():
        return json.loads(
            command(["exec", "-T", "dagster-code", "python", "-c", probe])
        )

    before = objects()
    assert not before["objects"], "Clean-start test requires an empty fixture bucket"
    address = command(["port", "dagster-webserver", "3000"]).strip()
    base = "http://" + address

    def graphql(document, variables=None):
        request = Request(
            base + "/graphql",
            data=json.dumps({"query": document, "variables": variables or {}}).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urlopen(request, timeout=30) as response:
            payload = json.load(response)
        assert not payload.get("errors"), payload
        return payload["data"]

    graphql(
        'mutation{reloadRepositoryLocation(repositoryLocationName:"tlcn_m1_observe"){__typename}}'
    )
    runs = []

    def launch(source, writes, snapshot=None):
        config = {
            "source": source,
            "snapshot": snapshot or source + "_minimal.json",
            "ingest_date": "2026-01-01",
            "execute_writes": writes,
        }
        params = {
            "selector": {
                "repositoryLocationName": "tlcn_m1_observe",
                "repositoryName": "__repository__",
                "jobName": "import_bronze",
            },
            "mode": "default",
            "runConfigData": {"ops": {"bronze_importing": {"config": config}}},
        }
        result = graphql(
            "mutation($p:ExecutionParams!){launchRun(executionParams:$p){"
            "__typename ... on LaunchRunSuccess{run{runId}}}}",
            {"p": params},
        )["launchRun"]
        assert result["__typename"] == "LaunchRunSuccess", result
        rid = result["run"]["runId"]
        runs.append(rid)
        for _ in range(120):
            status = graphql(
                "query($id:ID!){runOrError(runId:$id){... on Run{status}}}", {"id": rid}
            )["runOrError"]["status"]
            if status in ("SUCCESS", "FAILURE", "CANCELED"):
                break
            time.sleep(1)
        assert status == "SUCCESS", (rid, status)
        collect = """import json,sys
from dagster import DagsterInstance
rid=sys.stdin.read().strip()
with DagsterInstance.get() as i:
 logs=i.all_logs(rid)
 assert not any(e.dagster_event and e.dagster_event.event_type_value ==
                'STEP_UP_FOR_RETRY' for e in logs)
 summaries=[]
 for record in logs:
  e=record.dagster_event
  if e and e.event_type_value=='STEP_OUTPUT':
   metadata=e.event_specific_data.metadata
   if 'summary' in metadata:summaries.append(metadata['summary'].value)
 assert len(summaries)==1
 summary=summaries[0]
 if summary.get('operation')=='already_published':
  assert any('Thành công, không có dữ liệu mới được cập nhật' in e.user_message
             for e in logs)
 print(json.dumps(summaries[0]))
"""
        summary = json.loads(
            command(["exec", "-T", "dagster-code", "python", "-c", collect], rid)
        )
        print(
            source,
            rid,
            summary["state"],
            summary.get("operation", "DRY_RUN"),
            flush=True,
        )
        return summary

    assert launch("tripadvisor", False)["state"] == "DRY_RUN"
    assert objects() == before
    snapshots = {
        source: f"{source}_minimal.json"
        for source in ("tripadvisor", "foody", "tiktok", "vexere")
    }
    trends_snapshot = os.getenv("TLCN_GOOGLE_TRENDS_TEST_SNAPSHOT")
    if trends_snapshot:
        snapshots["google_trends"] = trends_snapshot
    events_snapshot = os.getenv("TLCN_TOURISM_EVENTS_TEST_SNAPSHOT")
    if events_snapshot:
        snapshots["tourism_events"] = events_snapshot
    first = {}
    for source, snapshot in snapshots.items():
        result = launch(source, True, snapshot)
        assert result["state"] == "VERIFIED" and result["operation"] == "published"
        assert result["rows_updated"] == result["accepted_records"] > 0
        if source in {"google_trends", "tourism_events"}:
            if snapshot.lower().endswith(".csv"):
                assert result["batch_count"] > 1
            assert result["published_batches"] == result["batch_count"]
            for batch in result.get("batches", [result]):
                batch_id = batch["batch_id"]
                assert batch["parquet_key"] == (
                    f"bronze/{source}/ingest_date=2026-01-01/"
                    f"batch_id={batch_id}/part-00000.parquet"
                )
                assert batch["manifest_key"] == (
                    f"bronze/_manifests/{source}/{batch_id}.json"
                )
        first[source] = result
    committed = objects()
    assert len(committed["objects"]) == 3 * sum(
        result["batch_count"] for result in first.values()
    )
    for source, snapshot in snapshots.items():
        result = launch(source, True, snapshot)
        assert (
            result["operation"] == "already_published" and result["state"] == "VERIFIED"
        )
        assert result["rows_updated"] == 0
        assert result["published_batches"] == 0
        assert result["skipped_batches"] == first[source]["batch_count"]
        assert [batch["object_pins"] for batch in result.get("batches", [result])] == [
            batch["object_pins"] for batch in first[source].get("batches", [first[source]])
        ]
    assert objects() == committed, (
        "Rerun changed objects or their modification timestamps"
    )
    print("ISOLATED_INITIAL_RERUN_PASS", json.dumps(runs), flush=True)
