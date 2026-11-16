"""Opt-in real Dagster → isolated MinIO fixture imports, never production.

Requires an explicitly prepared disposable Compose project, fresh fixture bucket
and tests/fixtures mounted as the Dagster input directory. No model/crawler involved.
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

    def launch(source, writes):
        config = {
            "source": source,
            "snapshot": source + "_minimal.json",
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
 assert not any(e.dagster_event and e.dagster_event.event_type_value in
                ('ASSET_MATERIALIZATION','STEP_UP_FOR_RETRY') for e in logs)
 summaries=[]
 for record in logs:
  e=record.dagster_event
  if e and e.event_type_value=='STEP_OUTPUT':
   metadata=e.event_specific_data.metadata
   if 'summary' in metadata:summaries.append(metadata['summary'].value)
 assert len(summaries)==1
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
    first = {}
    for source in ("tripadvisor", "foody", "tiktok", "vexere"):
        result = launch(source, True)
        assert result["state"] == "VERIFIED" and result["operation"] == "published"
        first[source] = result
    committed = objects()
    assert len(committed["objects"]) == 12  # Four staged/final/manifest triples.
    for source in first:
        result = launch(source, True)
        assert (
            result["operation"] == "already_published" and result["state"] == "VERIFIED"
        )
        assert result["object_pins"] == first[source]["object_pins"]
    assert objects() == committed, (
        "Rerun changed objects or their modification timestamps"
    )
    print("ISOLATED_INITIAL_RERUN_PASS", json.dumps(runs), flush=True)
