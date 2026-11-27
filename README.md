# TLCN Travel Intelligence Platform

Repository foundation for the Vietnam Travel Intelligence Platform.

## Development

This project uses `uv` for Python environments and dependency management.

```bash
uv sync
uv run ruff check .
uv run pytest
uv run python -c "import travel_intelligence; print(travel_intelligence.__name__)"
```

## G01 lakehouse compatibility spike

TASK-001 adds a minimal MinIO, PostgreSQL JDBC Catalog, Spark/Iceberg, and Trino
integration stack. Copy `.env.example` to `.env`, replace every credential, and
run the complete compatibility gate:

```bash
./scripts/g01/run-g01.sh
```

The runner builds and starts the stack, executes G01-01 through G01-08, restarts
the persistent services without deleting volumes, and writes non-secret evidence
to `tests/e2e/evidence/g01/`. See `docs/technical/compatibility-matrix.md` for the
verified dependency set and `infra/runtime.lock` for the runtime lock manifest.

The Spark History Server is available at `http://localhost:18080`. Spark event
logs are stored in the persistent `spark_events` volume and remain available
after application containers exit. Start it with:

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml up -d spark-history-server
```

Spark runs in single-host Standalone mode with one master and one worker. The
master UI is available at `http://localhost:8088`, and the worker UI at
`http://localhost:8089`. Start the cluster and its stable client-mode driver
with:

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  up -d spark-master spark-worker spark
```

Submit Python jobs from the stable `spark` driver service so executors can
connect back to its fixed RPC and block-manager ports:

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  exec -T spark /opt/entrypoint.sh driver \
  /workspace/scripts/smoke/spark_iceberg_smoke.py verify
```

Application code chooses `SPARK_MASTER_URL` from the environment and falls back
to `local[2]` only outside the Compose Standalone runtime.

Product logic, source ingestion, orchestration, and serving applications remain
out of scope.

## Weather Kafka connectivity check

The `weather-kafka` Compose project runs a single Kafka KRaft broker with a
persistent volume. The Python smoke producer connects from the host at
`127.0.0.1:29092`. The Spark smoke consumer connects on the Compose network at
`kafka:9092`. Use this project for synthetic connectivity messages.

From the repository root, start Kafka and create the two weather topics:

```bash
docker compose -p weather-kafka -f infra/compose/compose.kafka.yaml \
  up -d --wait --wait-timeout 120 kafka
scripts/kafka/create_topic.sh
```

The topic script is safe to rerun. It creates `weather.raw.hourly` and
`weather.raw.daily` with one partition each.

With the existing `travel-lakehouse-g01-spark:latest` image available, check
both topics. Each check starts a short-lived Spark container on the Kafka
network, resolves the Kafka connector from Maven, and runs a Structured
Streaming query in local mode.

```bash
for topic in weather.raw.hourly weather.raw.daily; do
  message_id="smoke-$(python3 -c 'from uuid import uuid4; print(uuid4())')"
  uv run --no-project --with-requirements scripts/kafka/requirements.txt \
    python scripts/kafka/produce_smoke.py --topic "$topic" --message-id "$message_id"
  docker run --rm --pull never --network weather-kafka_default \
    --mount "type=bind,src=$PWD/scripts/kafka,dst=/checks,readonly" \
    --entrypoint /opt/spark/bin/spark-submit travel-lakehouse-g01-spark:latest \
    --master 'local[2]' --conf spark.eventLog.enabled=false \
    --conf spark.jars.ivy=/tmp/weather-kafka-ivy \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 \
    /checks/check_spark_connection.py \
    --topic "$topic" --message-id "$message_id"
done
```

The producer and consumer print matching `topic`, `partition`, `offset`, and
`message_id` values for each message. The Spark check exits with an error if the
specified message is absent or the query times out. To stop the Kafka broker
while keeping its topics and messages on disk, run:

```bash
docker compose -p weather-kafka -f infra/compose/compose.kafka.yaml stop kafka
```

## Qdrant infrastructure

The Compose stack includes pinned Qdrant image qdrant/qdrant:v1.14.1, bound to
localhost ports 6333/6334 and persisted in the named qdrant_data volume at
/qdrant/storage. It has no dependency on Spark, Trino, MinIO, or PostgreSQL.

Provision the two TripAdvisor retrieval collections from the embedding and
serving YAML configuration with:

    QDRANT_URL=http://127.0.0.1:6333 +      UV_CACHE_DIR=/tmp/travel-uv-cache uv run python scripts/qdrant/provision.py

The command is idempotent and refuses incompatible vector or payload-index
schemas without deleting or recreating collections. See
docs/tasks/TASK-004B-completion.md for the restart-persistence smoke-test
runbook.

## Configuration and contracts

Root-level enrichment configuration is under configs/:

- configs/enrichment/sentiment/pipeline.yaml and aspect_keywords.yaml define
  preprocessing, segmentation, negation, thresholds, and the preserved
  seven-aspect taxonomy.
- configs/models/visobert.yaml defines the ViSoBERT classification contract.
- configs/models/embedding.yaml intentionally leaves retrieval-model selection
  and vector dimension unconfigured.
- configs/serving/qdrant.yaml defines serving names and environment-based
  connection settings without credentials.

Configuration is loaded and fingerprinted by
travel_intelligence.common.configuration; paths are resolved from the
repository root. TASK-004A defines read-only TripAdvisor Silver eligibility and
proposed sentiment schemas. It does not run inference, create enrichment
tables, generate embeddings, or mutate live Iceberg data.

## Read-only FastAPI foundation

With Trino running on host port 8080, use the approved Gold v2 snapshot pins and start
the API:

```bash
export TRINO_SCHEMA=gold_v2
uv run uvicorn travel_intelligence.api.main:app \
  --host 0.0.0.0 --port 8000 --reload
```

Then check liveness, Gold readiness, and OpenAPI documentation:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/ready
```

Open `http://localhost:8000/docs` in a browser. Trino connection, CORS, and
snapshot settings are documented in `.env.example`. The API is read-only.
`/ready` verifies the four configured Gold v2 snapshots.

The legacy `travel.silver` and `travel.gold` namespaces were retired. Their
30 tables have been dropped; the 14 Silver v2 and four Gold v2 tables, including
their historical snapshots, are preserved. Legacy CLI entrypoints and
persistence adapters fail explicitly with `RETIRED`. Native v2 is the future
enrichment path; exact legacy-enrichment reproduction is no longer supported.
The old market/coverage API routes and unused frontend analytics client have
been removed. Current UI screens use the TripAdvisor v2 API.

Qdrant indexing now requires explicit Silver v2 review/sentiment/aspect snapshot
IDs and a Silver build ID. `scripts/qdrant/tripadvisor_index.py` defaults to a
read-only input check; aspect documents use full review text with
`text_basis=review`, keeping prediction IDs without fabricated segment metadata.
Generation identity is derived from snapshot pins, build ID, embedding and
chunking contracts. Index writes require `--execute-writes` and a shared durable
`--state-file` (or `QDRANT_GENERATION_STATE`). A complete, verified generation
becomes searchable only after explicit `--activate`; search resolves ACTIVE
from that same state file and fails clearly if none exists. No Qdrant rebuild
was performed during retirement or generation-safety implementation.

MiniLM uses the current local artifacts and fingerprints their actual weights,
tokenizer and inference configs. The configured revision is reference metadata;
remote checksum equality is not required. Indexing/search must match the same
local content fingerprint. Run `python -m scripts.qdrant.minilm_preflight` in the
Spark runtime to check a tiny bilingual sample without indexing or activation.

For a clean Qdrant pipeline start, initialize the Compose services and persistent
state permissions, then run these steps from `/workspace` in the Spark runtime:

```bash
python3.11 -m scripts.qdrant.provision_minilm
python3.11 -m scripts.qdrant.minilm_preflight
python3.11 -m scripts.qdrant.tripadvisor_index --help
```

Configure `SILVER_READY_MANIFEST` for the Silver writer and Qdrant CLI. After
verification, Silver `mark_ready()` atomically exports its checksummed READY
manifest there; indexing consumes its build ID and exact snapshot pins without
manual re-entry. Compose sets this through `SILVER_READY_MANIFEST_PATH` on the
persistent volume. For an already committed build without a saved handoff,
`python3.11 -m scripts.qdrant.prepare_silver_input --help` describes the read-only
exporter: it verifies explicit approved pins before saving a `VERIFIED_INPUTS`
handoff. It does not infer readiness from latest tables. Manifest inputs and
manual CLI pins cannot be combined; there is no latest-state fallback.

The index CLI defaults to read-only and
provisions compatible collections only with `--execute-writes`. Model provisioning
downloads pinned files without reserializing them, resumes its staging download,
and never overwrites an existing model directory. `MINILM_MODEL_PATH`,
`QDRANT_GENERATION_STATE`, `EMBEDDING_CONFIG`, `QDRANT_CONFIG`, and `QDRANT_URL`
control deployment paths/configuration. Compose maps model/state paths to a
persistent volume initialized for the Spark UID; host CLI paths are independent.

Real Qdrant clean-start/rerun/recovery tests are opt-in in
`tests/integration/test_qdrant_lifecycle_real.py`. They require the isolated
`qdrant-integration` service from `infra/compose/compose.qdrant-test.yaml`, explicit
test snapshot/build inputs and a writable test work directory. The test provisions
two new model directories, uses a bounded real Silver sample and performs recovery
in a child process. It does not establish full-corpus production acceptance.

## Dagster M1 — read-only control plane (READY)

Three services run one code location with PostgreSQL metadata and persistent
compute logs. UI: `http://localhost:3000` (`DAGSTER_UI_PORT` configurable).
`observe_current_v2` is the M1 observation job. Each physical table
in `travel.silver_v2` and `travel.gold_v2` is one external asset, keyed
`iceberg/<schema>/<table>`. Bronze and Qdrant remain separate external assets.
No ETL, inference, indexing, activation, schedules,
sensors, automatic retries or interrupted-worker recovery are enabled.

The isolated image pins Dagster/webserver1.12.8, dagster-postgres0.28.8,
SQLAlchemy2.0.56 and psycopg2-binary2.9.13, with explicit
`postgresql+psycopg2`. Project/Spark/API dependencies are unchanged.
Runtime evidence and limitations: `docs/tasks/Dagster_M1_Implementation.md`.

For a fresh deployment:

1. Start the existing PostgreSQL/Trino/MinIO/Qdrant prerequisites using their
   documented setup. Configure `DAGSTER_DB_USER=dagster_m1`,
   `DAGSTER_DB_NAME=dagster_metadata` and a secret `DAGSTER_DB_PASSWORD` in local
   `.env`. Never commit credentials.
2. Build only the Dagster image. The database/role initialization below is
   idempotent and checks existing ownership/privileges; it never resets passwords.
   Supply existing PostgreSQL administrator credentials as exported environment
   variables `ICEBERG_DB_USER`/`ICEBERG_DB_PASSWORD` through your secure setup.
   They are passed only to the one-off initialization container, not the services.

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.dagster.yaml build dagster-webserver dagster-code
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.dagster.yaml run --rm --no-deps \
  -e ICEBERG_DB_USER -e ICEBERG_DB_PASSWORD --entrypoint python \
  dagster-code /opt/dagster/app/init_metadata.py --execute
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.dagster.yaml run --rm --no-deps --entrypoint dagster \
  dagster-code instance migrate
```

A fresh named volume inherits image ownership. For an existing M1 volume created
under the former UID10002, stop only Dagster services, then run this one-time,
Dagster-home-only ownership migration. Long-running services remain non-root
UID185; input/state mounts stay read-only and are never changed:

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.dagster.yaml run --rm --no-deps --user 0:0 \
  --entrypoint python dagster-code /opt/dagster/app/init_home.py
```

Iceberg assets are discovered from the existing Trino catalog on code-location
load. Reload the existing location in Dagster UI after catalog DDL. Each manual
observation reads current column metadata and Iceberg `$files` metadata, without
scanning business rows or tracking builds/snapshots. Row count is omitted when
delete files or missing file statistics prevent a reliable answer. Discovery
failure is a code-location load error; table metadata failures report UNKNOWN.

Optional `DAGSTER_BRONZE_PINS` points to a JSON list of existing BronzeObjectPin
entries under the read-only input mount. Qdrant uses its existing persistent
state/model read-only. Missing evidence reports UNKNOWN. Source code is mounted
read-only into `dagster-code` so the existing code location can be reloaded without
building a replacement image. No transformations or indexing are executed.

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.dagster.yaml up -d --no-deps \
  dagster-code dagster-webserver dagster-daemon
```

In UI select `observe_current_v2` → Launchpad → Launch Run. Each execution is
manual. Inspect each asset observation's outcome and verification scope: a
successful observation run may truthfully contain UNKNOWN sources. Inconsistent
explicit evidence fails the run. The daemon dispatches submitted runs one at a
time; upstream PASS never starts downstream processing.

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.dagster.yaml logs -f dagster-code dagster-daemon
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.dagster.yaml stop \
  dagster-webserver dagster-daemon dagster-code
```

Stop preserves database/log volumes and affects only Dagster. Never use `down -v`.
Isolated unit tests: `tests/unit/test_dagster_m1.py`; live opt-in tests:
`DAGSTER_M1_TEST_URL=http://localhost:3000` with
`tests/integration/test_dagster_m1_runtime.py`. Persistence test additionally uses
`DAGSTER_M1_PERSISTENCE_RUN_ID` saved before a separate Dagster-only restart.
These tests submit read-only runs and write only Dagster metadata.

## Dagster M2.1 — manual read-only jobs (READY)

The existing location exposes `validate_bronze` and `plan_gold` beside M1's
observation job. Both require explicit Run Config. Examples, authoritative test
inputs, Run IDs and test evidence are in
`docs/tasks/Dagster_M1_Implementation.md` under M2.1 completion.

Only `dagster-code` uses `travel-intelligence-dagster-code:spark-m21`, built from
the existing verified Spark image with Dagster in an isolated Python venv.
Webserver/daemon retain the lightweight M1 image. Start the existing Spark
master/worker and storage/catalog services first; no new cluster is created.
On a clean machine, build the existing Spark image before the code image.
`DAGSTER_SPARK_BASE_IMAGE` selects that verified base; `DAGSTER_SPARK_MASTER_URL`
selects the existing master (default spark://spark-master:7077). Credentials stay
in local env; Spark config/JARs and event-log volume reuse existing infrastructure.

Manual `plan_gold` submits only `scripts/gold/plan_tripadvisor_gold_mvp.py`.
It streams redacted Spark logs, propagates failures/exit codes and cleans the
submit/JVM/Python process group on timeout or safe cancellation. Valid PLAN and
live cancellation have passed. Bronze validation has passed on a real2,855-row
Foody batch. INITIAL/RESUME/REFRESH/write flags remain unavailable. Queue1, zero
retries, no downstream execution, schedules, sensors or automatic recovery.
No Gold/Silver/Bronze writes or Qdrant changes.

## FastAPI + React startup

Semantic Search Playground is available at `/semantic-search`. It uses the
existing ACTIVE Silver v2 Qdrant generation, separately from Trino analytics;
Explore remains keyword/geography search. Both-mode retrieves separate review and
aspect rankings, with top_k applied to each group. The UI groups those hits by
place and review, showing actual entity names, original TripAdvisor links, full
review text and inference labels. Technical model/version/ID information remains
internal. Entity metadata is resolved in one parameterized Trino query using
pinned Gold dim_place, the ACTIVE review snapshot and an explicit
`TRIPADVISOR_SOURCE_RECORD_SNAPSHOT`; there is no latest fallback or guessed URL.
Semantic status checks the query model/Qdrant, while entity-card responses also
require Trino and the configured lineage snapshot. Invalid or missing entity
lineage fails closed; it is not silently fabricated or removed.

For a new environment, provision the model using the existing Qdrant instructions
above and complete the approved indexing pipeline before expecting search ready.
Do not copy a generation ID or fabricate state. `GET /api/v1/search/status` reports
not ready and search returns503 if model/state/index dependencies are missing.
Restart the API after provisioning initially absent model/state so its lifespan
initializes the query model. No HTTP endpoint downloads models or starts indexing.

Compose mounts `qdrant_generation_state` read-only into the non-root API; the API
joins group185 for reading. State init prepares existing state permissions; every
future indexer atomic save uses0640 before replacement. API cannot write/activate
state. Do not replace this with chmod777 or manual chmod after each index run.
`MINILM_CONTAINER_MODEL_PATH`, `QDRANT_CONTAINER_STATE_PATH`, `QDRANT_URL`,
`QDRANT_REQUEST_TIMEOUT_SECONDS`, `SEMANTIC_SEARCH_ENABLED` and
`SEMANTIC_CPU_THREADS` configure the runtime. Inference uses project-pinned CPU
dependencies, one loaded model per API process, and a lock serializes model access.

Read-only live tests (after startup) and an opt-in disposable clean-volume check:

```bash
SEMANTIC_API_TEST_URL=http://127.0.0.1:8000 uv run pytest -q tests/integration/test_semantic_api.py
node tests/e2e/semantic_playground.mjs
uv run python -m scripts.smoke.semantic_clean_volume --execute
```

The browser test requires Chrome and Node22; paths/URLs can be configured using
`CHROME_BIN`, `SEMANTIC_UI_TEST_URL`, `SEMANTIC_BROWSER_OUTPUT`. Screenshots are
local artifacts that can contain displayed review text. The clean-volume check
creates a unique test volume, proves missing state fails closed, provisions the
real model through the existing downloader, and compares its actual fingerprint.
It never indexes or copies ACTIVE state; it leaves the test model volume for
inspection and stops only its own disposable API container.

The application services extend the existing lakehouse Compose project; they
do not initialize or mutate lakehouse data. Copy `.env.example` to `.env`, keep
the approved TripAdvisor build/snapshot pins, then run:

```bash
docker compose --env-file .env \
  -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.app.yaml \
  up -d --build api frontend
```

Open the UI at `http://localhost:5173`, API documentation at
`http://localhost:8000/docs`, and liveness at `http://localhost:8000/health`.
Stop only the application containers with:

```bash
docker compose --env-file .env \
  -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.app.yaml \
  stop frontend api
```

Use `docker compose ... logs -f api frontend` for troubleshooting. The API must
use `TRINO_HOST=trino` inside Compose, while `VITE_API_BASE_URL` must remain a
browser-accessible host URL such as `http://localhost:8000`. If local ports are
occupied, change `API_PORT`, `UI_PORT`, `VITE_API_BASE_URL`, and `CORS_ORIGINS`
together. Client-side route refreshes are served by the Vite development
server in this local/demo setup.
