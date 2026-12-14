"""Opt-in bootstrap checks on an explicitly isolated, empty Compose project.

Example: RUN_BOOTSTRAP_REAL=1 TLCN_BOOTSTRAP_TEST_PROJECT=tlcn-t2-bootstrap-test
uv run pytest tests/integration/test_bootstrap_real.py -q
Project creation is explicit through scripts/setup/bootstrap.py; no cleanup here.
"""

import json
import os
import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.skipif(
    os.getenv("RUN_BOOTSTRAP_REAL") != "1",
    reason="explicit disposable project required",
)


def test_real_empty_schema_bootstrap():
    project = os.environ.get("TLCN_BOOTSTRAP_TEST_PROJECT", "")
    assert re.fullmatch(
        r"tlcn-(?:t2-bootstrap-test|bootstrap-test-[a-z0-9-]+)", project
    )
    command = [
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
        "exec",
        "-T",
        "dagster-code",
        "python",
        "-c",
    ]
    probe = """import json,os,psycopg2
from dagster import DagsterInstance
from orchestration.dagster.definitions import defs
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from scripts.setup.iceberg_tables import definitions
from pathlib import Path
db=TrinoDatabase(ApiSettings.from_env())
counts={}
for qualified in definitions():
 schema,table=qualified.split('.')[1:]
 rows=db.fetch_all(f'SELECT count(*) AS n FROM {qualified}')[0]['n']
 query=f'SELECT count(*) AS n FROM travel.{schema}."{table}$snapshots"'
 snapshots=db.fetch_all(query)[0]['n']
 assert rows==snapshots==0,(qualified,rows,snapshots)
 counts[qualified]={'rows':rows,'snapshots':snapshots}
d=defs()
keys=[k.to_user_string() for a in d.assets for k in (a.keys if hasattr(a,'keys') else {a.key})]
assert len(keys)==len(set(keys))
assert {
 'iceberg/gold_v2/region', 'iceberg/gold_v2/province', 'iceberg/gold_v2/destination'
} <= set(keys)
assert len(d.jobs)==14 and not d.schedules and not d.sensors
with DagsterInstance.get() as i:
 assert i.run_storage.__class__.__name__=='PostgresRunStorage'
c=psycopg2.connect(host='postgres',dbname=os.environ['DAGSTER_DB_NAME'],user=os.environ['DAGSTER_DB_USER'],password=os.environ['DAGSTER_DB_PASSWORD'])
with c.cursor() as q:
 q.execute('SELECT rolsuper,rolcreatedb,rolcreaterole FROM pg_roles '
           'WHERE rolname=current_user')
 assert q.fetchone()==(False,False,False)
 q.execute("SELECT count(*) FROM information_schema.tables WHERE table_schema='public'")
 assert q.fetchone()[0]>0
c.close()
assert not Path(os.environ['QDRANT_GENERATION_STATE']).exists()
print(json.dumps({'tables':counts,'assets':len(d.assets),'jobs':len(d.jobs),'metadata_storage':'postgres'}))
"""
    result = subprocess.run(
        command + [probe],
        cwd=ROOT,
        check=True,
        text=True,
        capture_output=True,
        timeout=180,
    )
    value = json.loads(result.stdout)
    assert len(value["tables"]) == 21
