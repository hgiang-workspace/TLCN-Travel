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

## Lakehouse runtime

The Compose stack connects MinIO, the PostgreSQL JDBC Catalog, Spark/Iceberg,
and Trino. Copy `.env.example` to `.env` and set the credentials before starting
the stack. See `infra/runtime.lock` for the runtime versions.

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

Submit Python jobs from the `spark` driver service so executors can connect to
its RPC and block-manager ports. Application code chooses `SPARK_MASTER_URL`
from the environment and falls back to `local[2]` outside Compose.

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
2. Build the existing Spark base image first (`docker compose --env-file .env
   -f infra/compose/compose.lakehouse.yaml build spark`), then the Dagster images.
   The database/role initialization below is idempotent and checks existing
   ownership/privileges; it never resets passwords. The current Compose code
   service receives `ICEBERG_DB_USER`/`ICEBERG_DB_PASSWORD` from `.env` for Spark
   catalog access and initialization. Do not override them with empty host env
   values via `run -e NAME`. Configure a nonempty `DAGSTER_DB_PASSWORD` first.

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.dagster.yaml build dagster-webserver dagster-code
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.dagster.yaml run --rm --no-deps \
  --entrypoint python \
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
uv run python -m scripts.smoke.semantic_clean_volume --execute
```

The clean-volume check creates a unique test volume, proves missing state fails
closed, provisions the real model through the existing downloader, and compares
its actual fingerprint.
It never indexes or copies ACTIVE state; it leaves the test model volume for
inspection and stops only its own disposable API container.

The application services extend the `travel-lakehouse` Compose project. The
base Compose file includes Kafka, available as `kafka:9092` within the project
and as `travel-lakehouse-kafka` in Docker.

From the repository root, manage the full project with:

```bash
docker compose --env-file .env \
  -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.dagster.yaml \
  -f infra/compose/compose.app.yaml \
  up -d
```

On a host upgrading from `travel-lakehouse-g01` and `weather-kafka`, keep both
old projects stopped. Add `-f infra/compose/compose.reuse-volumes.yaml` after
the other Compose files whenever creating or recreating services so they reuse
the existing volumes. Include both the Dagster file and the volume override
when using the override. Fresh installations use new project volumes.

The application services read published lakehouse data. They
do not initialize or mutate lakehouse data. On a fresh installation, copy
`.env.example` to `.env`. Keep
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

## Business-process Gold and migration history

**Requested simplification (2026-12-02):** the owner approved removing
dim_weather_point and dim_trends_request. The isolated
[compact B2B v3 candidate](docs/tasks/Gold_B2B_Compact_V3_2026-12-02.md) is prepared
with 19 tables (9 dimensions, 8 Facts, 2 bridges), inlining all point/request
business attributes in the monthly Facts. The owner then clarified rebuilding
all Facts/Dimensions by business process: `dim_event` now contains source
occurrence geography/dates, replacing `fact_event_occurrence`. A reusable
`fact_comment_occurrence` covers all 13241 deduplicated comments, including
emoji-only comments and their evidence. The table count remains 19 with a
different composition; schemas have 370 columns and 50 references.
`dim_source`, `dim_source_place` and `dim_video` each retain their distinct role.
The [current full schema](docs/tasks/Gold_Conformed_Redesign_2026-12-01.md) lists
business grains, shared dimensions, per-Fact diagrams and every field.
Search is central to
trend analysis, with Events attached as lists and explicitly selected Weather
points aligned by month. Three charts now have prepared backend-driven clients;
no extra Fact is created for a chart. See the
[business analytics increment](docs/tasks/Business_Analytics_Rebuild_2026-12-02.md).

Owner-run command for tests, isolated Gold PLAN/WRITE, Trino counts/FKs, rerun,
and ten reusable analytical query checks, with no API/frontend switch:

```powershell
& .\scripts\smoke\rebuild_business_analytics.ps1 -BuildGold -GoldOnly
```

Use `-Deploy` instead of `-GoldOnly` for the separately gated Search/Events/Weather
API reconciliation and frontend build after accepting the model. Owner acceptance
on 2026-12-02 passed Gold WRITE/readback, all 19 count/key checks, 50 FK checks,
10 reusable query counts and same-snapshot rerun. The owner also passed the API
cutover/live reconciliation and frontend build for `conformed_v3`, release
`sha256:67368d7e45dbfb19d25458fc9e89139cc62be9a160499542c0ab3f19660a9496`.
`artifacts/business-analytics-smoke.json` reports 63 weather points, 64 search
groups, 57 mapped events and 82 selected months; browser visual acceptance is
still NOT VERIFIED. No rebuild is needed for this unchanged accepted release.
Foody, TripAdvisor, transport, TikTok and semantic serving are unchanged in this
increment. The original
`/api/v1/events` keeps its contract; new chart projections use `/api/v1/analytics`.

**Next model increment (2026-12-02):** the owner requested removing `dim_video`
and `dim_source_place`. The [V4 schema and field dictionary](docs/tasks/Gold_B2B_Inline_Identities_V4_2026-12-02.md)
has 17 tables: 7 dimensions, 8 Facts and 2 bridges. Source identities and context
are inlined in Facts/Bridge; retained measures and NULLs are checked. The new
builder reads acknowledged V3 snapshots and writes only the isolated V4 namespace.
Owner-run command: `& .\scripts\smoke\rebuild_slim_gold.ps1`.
V4 owner artifacts now contain PASS for counts/FKs/native membership/query grains
and same-snapshot rerun; the accepted V4 recipe remains unchanged. These model
checks do not switch the active API/UI release.

**Latest requested model (2026-12-02):** [V5 schema and all Fact diagrams](docs/tasks/Gold_B2B_Simple_V5_2026-12-02.md)
remove `dim_aspect` and inline its code/name/taxonomy in the review-aspect Fact.
`dim_operator` becomes `dim_transport_operator`, preserving its keys and values.
V5 has 16 tables: 6 dimensions, 8 Facts and 2 bridges. Run
`& .\scripts\smoke\rebuild_simple_gold.ps1` for tests, isolated V5 PLAN/WRITE,
Trino checks and rerun. Owner artifacts on 2026-12-02 confirm V5 Gold PASS:
16 count/key checks, 41 FK checks, 4 native membership checks, 10 analytical query
counts and unchanged-snapshot rerun. Accepted release:
`sha256:9c006c915030b8bf2264b6fd22cbc928fb43f7f9a38945543e846b8af33ecb92`.
No rebuild is needed for this unchanged release. The active serving manifest
now pins V5 for the Search–Events–Weather API group.

V5 Search–Events–Weather API support and a [bounded cutover workflow](docs/tasks/Analytics_V5_Cutover_2026-12-02.md)
were accepted by the owner on 2026-12-02 at 23:09:17 Vietnam time. Receipt
`artifacts/api-v5-cutover-smoke.json` reports PASS: 73 tests, equal values for all
5,166 weather / 5,248 search / 57 mapped event projection rows, consistent V5
snapshot pins and unchanged API values including 82 selected months. The active
manifest and rollback manifest match the receipt. No Gold rebuild, cutover rerun
or frontend contract change is needed. Browser visual acceptance is still NOT
VERIFIED. The source selections in that receipt describe the 2026-12-02 state;
see the 2026-12-10 update below. The cutover workflow remains available for an
explicit future release, with value checks and rollback.

**Five primary Facts serving (2026-12-10):** Search and Weather retain their pinned
V5 adapters. Foody map, price/rating and geography measurements now read V5
`fact_place_observation`; the dashboard aspect counts/mentions read
`fact_review_aspect_snapshot`; transport reads `fact_transport_offer_snapshot`.
`GET /api/v1/analytics/model` reports `chart_cutover_active=true` on the tested
deployment. These are query-source changes, not just catalog labels. Boundaries,
source metadata and legacy sentiment response fields retain verified context;
TikTok/wordcloud retain their auxiliary sources. Semantic and place-detail APIs
are outside this chart cutover. Existing physical schemas are preserved.
The source manifest is `configs/serving/five_fact_charts.json`; disable the new
adapter bundle with `FIVE_FACT_CHARTS_ENABLED=false` and recreate only the API to
roll back. Startup validates all seven pinned tables and context compatibility
before activating the bundle; otherwise prior adapters remain selected.
Observed checks: 61 Python tests, 14 frontend tests, 71 live-data shadow comparisons
and a post-deploy nine-endpoint smoke probe. See
[five-Fact chart cutover](docs/tasks/Five_Fact_Chart_Cutover_2026-12-10.md).

**Current B2B model direction (2026-12-01):** the owner requested one date
dimension and fewer unnecessary dimensions. The isolated
`travel.gold_candidate_conformed_v2` builder is prepared with 21 active tables:
11 dimensions, 8 Facts and 2 bridges. Monthly periods use day-1 keys in dim_date;
unused entity/domain catalogs are deferred and transport mode is an inline
attribute. See [Gold B2B v2](docs/tasks/Gold_B2B_Lean_V2_2026-12-01.md) for the
exact schema and owner-run tests/PLAN. Owner v2 PLAN passed schema/key/projection
checks: 21 tables, one dim_date, unchanged retained row counts and measures.
Owner v2 WRITE then completed with verified readback for all 21 tables and
matching PLAN counts. Owner Trino verification passed all 21 count/unique-key
checks and 55 reference checks with zero orphans, including both monthly-period
FKs to dim_date. Owner rerun acceptance passed for all 21 tables: already_present,
unchanged row counts and snapshot IDs, and verified readback. Local comparison
of WRITE/rerun reports confirmed the same release and no discrepancies on
2026-12-02. The owner also reported 25 targeted lean/social tests passed in 1.66s.
The candidate increment is PASS; only the Weather/Trends API group has since
passed the cutover acceptance below.
The next [Weather/Trends serving preflight](docs/tasks/Gold_B2B_V2_Weather_Trends_Preflight_2026-12-02.md)
prepared read-only old/new payload comparisons and governed pair inventory.
Owner Trino reconciliation passed Weather 5166 and Trends 5248 rows with no
missing, changed or duplicate rows. The paired-geography inventory is not executed.
The [Weather/Trends API switch](docs/tasks/Gold_B2B_V2_Weather_Trends_Cutover_2026-12-02.md)
uses shared startup selection and legacy fallback. Owner ran
`scripts/smoke/verify_weather_trends_cutover.ps1 -Deploy` and live smoke passed:
conformed_v2, 63 weather points/64 Trends series, 5166/5248 represented months,
82 selected months per source and 12 months for the 2020 weather filter.
`artifacts/weather-trends-cutover-smoke.json` records the exact release/snapshot
IDs; Codex only inspected that evidence. Browser visual acceptance is not verified.
Other serving sources and semantic pins are unchanged. The following v1 milestones
remain historical evidence, and all acknowledged v1 snapshots are unchanged.

The isolated Weather/Google Trends candidate uses shared date, month, source
and geography dimensions in `travel.gold_candidate_conformed_v1`.
`scripts.gold.build_conformed_m1` defaults to a read-only Spark PLAN; explicit
WRITE requires the current expected release ID. Existing `gold_v2`, API pins,
Qdrant and the product release remain unchanged. Only a source-label geography
pilot is configured; unknown weather mappings remain NULL.

Owner-reported verification on 2026-12-01 passed 31 tests, Spark snapshot
readback, Trino counts/unique keys for all 10 tables, 18 FK checks and an
idempotent rerun. This verifies the M1 candidate, not product cutover or the
remaining source migrations. Evidence and scope are recorded in
[Gold Conformed M1](docs/tasks/Gold_Conformed_M1_2026-12-01.md).

The next source migration starts with `scripts.gold.plan_conformed_m2`, a
read-only inventory of explicitly pinned Foody/TripAdvisor/Vexere Silver
snapshots. The owner reported all 12 input counts/unique keys matching their
recorded baselines, with `ready_for_m2_builder=true`. This does not validate
M2 mappings or change API pins. See
[Gold Conformed M2](docs/tasks/Gold_Conformed_M2_2026-12-01.md).

The M2 service mapper/builder includes the owner-approved raw requested-origin
and destination fields, preserving source labels when geography mapping is NULL.
Static checks are separate from owner-run tests and Spark/Trino acceptance;
product cutover has not been verified. Follow
[M2 builder](docs/tasks/Gold_Conformed_M2_Builder_2026-12-01.md) for validation
commands and [contract review](docs/tasks/Gold_Conformed_M2_Transport_Contract_Review.md)
for the approved scope.

The owner-run M2 PLAN on 2026-12-01 passed Spark schema and logical-key checks
for all 20 candidate tables, with 6855 place observations, 4000 review corpus
rows, 12176 grouped review-aspect rows and 338 transport offers. The owner then
completed WRITE with snapshot readback verified for all 20 tables; the shared
calendars were already present. Owner-run Trino verification then returned equal
counts/unique keys for all 20 tables and zero orphans for all 48 references.
The owner also completed an idempotent rerun: all 20 tables were already_present,
with unchanged counts and snapshot IDs, and verified readback. The owner then
reported 45 targeted tests passed in 0.66s. M2 candidate acceptance is PASS;
canonical identity/domain assignments and product cutover remain deferred.

M3 begins with `scripts.gold.plan_conformed_m3`, a read-only inventory of three
explicit Silver snapshots for Events, TikTok videos and comments. It checks
source keys, event dates/mapping, nested observation identities and comment-video
links without term extraction or relevance-based filtering. See
[Gold Conformed M3](docs/tasks/Gold_Conformed_M3_2026-12-01.md) for owner-run
tests and inventory commands. The owner inventory passed with 58 events, 3089
videos and 13241 comments, unique keys and no input issues. This does not verify
video relevance, event date precision or M3 Gold serving.

M3.1 prepares `scripts.gold.build_conformed_events` for two event tables sharing
the recomputed M1/M2 candidate dimensions. It retains 58 occurrences including one
unmapped venue and preserves unverified source date precision. TikTok migration
and API cutover remain separate. See
[M3 Events](docs/tasks/Gold_Conformed_M3_Events_2026-12-01.md). Owner-run Events
PLAN passed schema/key checks for 22 tables: 58 event identities/occurrences,
57 mapped and one unresolved, with all 58 date-precision statuses unverified.
Calendar now spans 2557 days/84 months; existing business Fact counts remain
unchanged. The owner completed Events WRITE with verified snapshot readback for
all 22 tables; both global calendars were extended. Owner Trino verification
passed 22 count/unique-key checks and 56 FK checks with zero orphans. The long
FK SQL was run via a file to avoid Windows command-line length limits. The owner
also verified an idempotent Events rerun: all 22 tables already_present, with
unchanged row counts/snapshot IDs and verified readback. The owner confirmed
32 Events/M3 tests passed. Events candidate acceptance is PASS; unverified event
date precision is preserved and no product cutover was performed.

M3.2 prepares atomic TikTok video history in the same conformed candidate,
with video dimensions, source-keyword memberships and per-observation Facts.
It shares NFC literal keyword identities with Trends when definitions match,
retains every source relevance group, and does not infer video location from
search targets. See [M3 Videos](docs/tasks/Gold_Conformed_M3_Videos_2026-12-01.md)
for owner-run tests and PLAN. Owner Videos PLAN passed schema/key/reconciliation
checks for 25 tables: 3089 videos, 3353 observations and 3148 memberships, with
292 new literal queries and no relevance filtering. Owner Videos WRITE completed
with verified readback for all 25 tables and counts matching PLAN; calendars were
already present. Video test output, Trino and rerun acceptance are pending.
Comment/cohort migration is not yet
implemented; existing APIs and the word cloud remain on their current pins.

### Fresh clone versus existing data

Starting Dagster does not restore Bronze objects, Iceberg tables/snapshots, model
artifacts or Qdrant generation state. See
`docs/tasks/Dagster_Clean_Clone_Readiness_Audit.md` for the checked prerequisites
and remaining clean-environment blockers. Clone the committed revision containing
all required changes; local uncommitted/untracked files are not reproduced by Git.
Rebuild `dagster-code` after changing `src/` or `configs/` because those paths are
copied into its image; restarting only reloads bind-mounted orchestration/scripts.
No fresh-machine end-to-end acceptance is claimed from current-host service health.


## Weather streaming PostgreSQL schema

On a fresh machine with an empty PostgreSQL volume, the Compose `postgres`
service creates the `weather_streaming` database and all five tables in its
`weather_streaming` schema during startup. It loads the locations in
`ingestion/collectors/openmeteo/province_long_lat.csv` with their matching
ingestion status rows. Start PostgreSQL and verify it from the repository root:

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml up -d --wait postgres
python3 scripts/postgres/weather_streaming_schema.py --compose --database weather_streaming --check
```

An existing PostgreSQL volume skips the initial bootstrap. For an existing
database, `--apply` can initialize the same schema using the shared SQL file.

To load the city CSV into an existing `weather_streaming` database, stream it
to the same seed script from the repository root:

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  exec -T postgres sh -ec \
  'exec psql -X -v ON_ERROR_STOP=1 -v seed_from_stdin=1 -U "$POSTGRES_USER" -d weather_streaming -f /docker-entrypoint-initdb.d/load-weather-cities.sql' \
  < ingestion/collectors/openmeteo/province_long_lat.csv
```

The seed uses the travel geography ID as `city_id` and sets the timezone to
`Asia/Ho_Chi_Minh` for new rows. Reruns preserve existing city and ingestion
status rows.

Use `scripts/postgres/weather_streaming_schema.py` with the name of an existing
database. `--check` verifies the five tables, column types, nullability, and keys
in a read-only transaction. `--apply` creates the `weather_streaming` schema and
its tables in one transaction, or verifies an existing installation. A partial
or incompatible installation is reported as an error.

For a database in the Compose `postgres` service, set `WEATHER_DB` to its name
and run from the repository root:

```bash
python3 scripts/postgres/weather_streaming_schema.py --compose --database "$WEATHER_DB" --apply
python3 scripts/postgres/weather_streaming_schema.py --compose --database "$WEATHER_DB" --check
```

For a direct connection, omit `--compose` and configure the local `psql` client
with `PGHOST`, `PGPORT`, `PGUSER`, and a libpq password file if required.

Insert each `weather_streaming.cities` row and its matching
`weather_streaming.ingestion_status` row in the same transaction. The foreign
key from `cities` to `ingestion_status` is checked at commit, so an ingestion
status row can be inserted after its city while enforcing the one-to-one
relationship.

## Open-Meteo forecast client

With Compose PostgreSQL running and `weather_streaming.cities` seeded, run one
fetch from the repository root. The city filter is useful for a live check:

```bash
uv run --locked --with-requirements scripts/weather/requirements.txt \
  python -m travel_intelligence.ingestion.openmeteo_forecast \
  --city-id vn-travel-geo:ha-noi
```

The JSON contains `hourly` (24 rows for today in Vietnam, with temperature and
rain) and `daily` (seven rows from tomorrow, with temperature min/max, rain and
maximum 10 m wind speed). `forecast_time` and `fetched_at` are UTC timestamps.
`forecast_date` is a Vietnam calendar date. Omit `--city-id` to fetch the catalog
one city at a time. This client runs once per invocation and prints to stdout.

Run the focused unit tests with `uv run --locked pytest -q
tests/unit/test_openmeteo_forecast.py`.

## Weather Kafka producer

With PostgreSQL, Kafka and both weather topics ready, start a Kafka reader in
one terminal before running the producer. Use `weather.raw.daily` in place of
`weather.raw.hourly` to inspect daily messages:

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic weather.raw.hourly \
  --partition 0 --offset latest --property print.key=true --timeout-ms 90000
```

From another terminal at the repository root, run one real publish for Hanoi:

```bash
flock -n /tmp/travel-weather-producer.lock \
  uv run --locked --with-requirements scripts/weather/requirements.txt \
  --with-requirements scripts/kafka/requirements.txt \
  python -m travel_intelligence.ingestion.weather_producer \
  --city-id vn-travel-geo:ha-noi
```

The producer prints one result per city. When a city's forecast is unchanged,
it reports `unchanged` with `published: 0`, and the reader sees no new message
for that city. Check the saved metrics and ingestion status:

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  exec -T postgres sh -ec \
  'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d weather_streaming' <<'SQL'
SELECT record_key, last_payload, published_at
FROM weather_streaming.producer_state
WHERE city_id = 'vn-travel-geo:ha-noi'
ORDER BY published_at DESC LIMIT 10;

SELECT city_id, status, last_checked_at, last_success_at, last_published_at, error_message
FROM weather_streaming.ingestion_status
WHERE city_id = 'vn-travel-geo:ha-noi';
SQL
```

`last_payload` contains only the weather metrics. The producer saves state for
acknowledged Kafka messages in the same PostgreSQL statement as the ingestion
status. If a process stops after an acknowledgment and before the save, a
subsequent run may send that record again.

For hourly operation, add this line with `crontab -e` after replacing the repo
path and verifying the paths to `flock` and `uv`. The cron run processes the
full catalog and uses the same lock as the manual run:

```cron
0 * * * * cd /absolute/path/to/travel-intelligent-lakehouse && /usr/bin/flock -n /tmp/travel-weather-producer.lock /usr/bin/uv run --locked --with-requirements scripts/weather/requirements.txt --with-requirements scripts/kafka/requirements.txt python -m travel_intelligence.ingestion.weather_producer >> "$HOME/weather-producer.log" 2>&1
```

If you changed the Kafka host port, pass `--bootstrap-server 127.0.0.1:<port>`.

## Weather Spark consumer

Use the Compose files that started the current project. For a project reusing
the earlier volumes, include the volume override as shown below. For a fresh
project, omit the last `-f` pair. From the repository root, define `compose`
in each Bash terminal where you use the array:

```bash
compose=(docker compose --env-file .env \
  -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.dagster.yaml \
  -f infra/compose/compose.app.yaml \
  -f infra/compose/compose.reuse-volumes.yaml)
```

To attach the checkpoint volume for the first time, wait for any application
using the `spark` driver to finish and recreate just that container. Set the
mount owner to the Spark UID once:

```bash
"${compose[@]}" up -d --no-deps --force-recreate --wait spark
"${compose[@]}" exec -T --user 0 spark chown 185:185 /var/lib/weather-checkpoints
```

Start the consumer in a terminal. Use one instance at a time for the two
checkpoints. The first launch reads the retained Kafka offsets and Maven may
download the Kafka connector. The Spark driver and worker images already
include the matching Hadoop 3.3.4 client JARs:

```bash
"${compose[@]}" exec \
  -e SPARK_APPLICATION_CORES=1 -e SPARK_EXECUTOR_CORES=1 -e SPARK_EXECUTOR_MEMORY=1g \
  -e SPARK_DRIVER_PORT=0 -e SPARK_BLOCK_MANAGER_PORT=0 \
  spark /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/weather-streaming-ivy \
  --exclude-packages org.apache.hadoop:hadoop-client-api,org.apache.hadoop:hadoop-client-runtime \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 \
  /workspace/scripts/weather/consume_forecasts.py
```

If Ivy reports `Host repo1.maven.org not found`, check DNS and access to Maven
Central from `spark`. Once access is restored, retry the consumer in the same
container to reuse the Ivy cache.

Run the weather producer for Hanoi and allow a 60-second trigger interval.
The consumer skips invalid messages with their topic, partition, and offset.
Hourly forecasts before today's Vietnam date and daily forecasts through today
are expired. The hourly `rain` and daily `rain_sum` fields are stored as
`precipitation` and `precipitation_sum`, respectively. Check the stored rows
in PostgreSQL:

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  exec -T postgres sh -ec \
  'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d weather_streaming' <<'SQL'
SELECT city_id, forecast_time, temperature_2m, precipitation, fetched_at, processed_at
FROM weather_streaming.hourly_forecast
WHERE city_id = 'vn-travel-geo:ha-noi' ORDER BY forecast_time LIMIT 5;

SELECT city_id, forecast_date, temperature_2m_max, temperature_2m_min,
       precipitation_sum, wind_speed_10m_max, fetched_at, processed_at
FROM weather_streaming.daily_forecast
WHERE city_id = 'vn-travel-geo:ha-noi' ORDER BY forecast_date LIMIT 7;
SQL
```

To check recovery, stop the consumer with Ctrl+C and run the same `spark-submit`
command. The queries resume from their `hourly` and `daily` checkpoints. Verify
that the same or older `fetched_at` leaves existing rows and `processed_at`
unchanged. A PostgreSQL failure fails the transaction and leaves the Spark batch
eligible for replay from its checkpoint.

## Weather REST API

In `.env`, set `WEATHER_DATABASE_URL` to
`postgresql://weather_api:<url-encoded-password>@postgres:5432/weather_streaming`,
replacing the placeholder with the password. Set it before the first Compose
startup to provision the reader automatically. On a fresh PostgreSQL volume,
`provision-weather-api-role.sh` runs after the city seed, applies the reader
grants, and sets the password from that URL. A blank DSN or a DSN for an external
server skips local provisioning.

For an existing PostgreSQL volume that still needs a reader, run the same grants
script from the repository root and set the password interactively. Reapplying
the grants leaves an existing password in place.

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  exec -T postgres sh -ec \
  'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d weather_streaming' \
  < scripts/postgres/weather_api_role.sql

docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  exec postgres sh -ec \
  'exec psql -X -U "$POSTGRES_USER" -d weather_streaming -c "\password weather_api"'
```

With an existing stack running, rebuild the API service using the same Compose
files used to start it. Include the existing volume override if the stack uses it.

```bash
docker compose --env-file .env \
  -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.app.yaml \
  up -d --no-deps --build api
```

```bash
api=http://localhost:8000
weather="$api/api/v1/weather"
city=vn-travel-geo:ha-noi

curl -fsS "$weather/cities"
curl -fsS "$weather/cities/$city/hourly"
curl -fsS "$weather/cities/$city/daily"
curl -fsS "$weather/cities/$city/ingestion-status"
curl -i "$weather/cities/unknown-city/hourly"
curl -i "$api/ready"
```

Hourly returns today's Vietnam window with an expected count of 24. Daily
starts tomorrow and covers the next seven Vietnam calendar days. UTC timestamps
use `Z`. Temperature is in Celsius, rain in millimeters and wind in km/h. A known
city without forecast rows returns `200` with `items: []`. An unknown city
returns `404`. Weather returns `503` if the database connection or query fails.
Subsequent requests can acquire a new connection when PostgreSQL is back.
`/ready` continues to check Gold on Trino. `last_published_at` tracks the Kafka
producer, while each forecast's `processed_at` tracks the stored forecast.

## Import JSON snapshots into Bronze through Dagster

`import_bronze` imports existing JSON snapshots for TripAdvisor, Foody, TikTok,
Vexere, Google Trends and tourism events. It also accepts combined Google Trends
CSV snapshots. Supply a source export that matches its adapter.

The input directory is selected by `DAGSTER_OBSERVATION_INPUT_DIR` and mounted
read-only at `/opt/dagster/inputs` in `dagster-code`. The default host directory
is `data/dagster-observation-inputs`. Place the JSON file there before launching.
Do not mount credentials or arbitrary host directories as ingestion inputs.

After changing `src/`, rebuild the code service to load the updated code from
its image. Use the same Compose files you used to start the stack, including
`compose.reuse-volumes.yaml` if it uses existing G01 volumes. For a stack
started with the lakehouse and Dagster files:

```bash
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.dagster.yaml up -d --no-deps --build dagster-code
```

Open the existing Dagster UI, reload its code location, select `import_bronze`
and supply Run Config (replace the file/source/date with your real input):

```yaml
ops:
  bronze_importing:
    config:
      source: tripadvisor
      snapshot: tripadvisor/tripadvisor_comments.json
      ingest_date: "2026-11-12"
      execute_writes: true
```

A manual write Run publishes Parquet and an accepted manifest in the initialized
`BRONZE_BUCKET`, then reads back and validates the objects in the same Run.
Default `execute_writes: false` only validates/adapts the local JSON. An unchanged
already-published batch returns `already_published` only after readback succeeds.
It reports `rows_updated: 0` and logs `Thành công, không có dữ liệu mới được cập nhật`.
Rerun an interrupted batch with the same source, input bytes and `ingest_date`;
the writer reuses valid stored bytes/timestamps and refuses conflicting objects.
If a published Parquet is missing/corrupt, the Run fails rather than claiming
success or silently overwriting it. There is no automatic retry or downstream
Silver materialization. Output metadata supplies the accepted manifest/object
pins for the next stage; no raw review text is written to Dagster metadata.

The shared single-file CLI uses the same adapters and Bronze writer as Dagster.
With MinIO credentials exported,
publish a real snapshot using:

```bash
uv run python -m scripts.ingestion.publish tripadvisor /path/to/tripadvisor.json \
  --allow-local-source --ingest-date YYYY-MM-DD
```

Replace `YYYY-MM-DD` with the intended ingestion date and retain it on an
interrupted batch rerun. Connection options are `--endpoint`, `--bucket` and
`--secure`. The bucket defaults to `BRONZE_BUCKET`, then `S3_BUCKET`, then
`travel-lakehouse`. Use Dagster `import_bronze` with `execute_writes: false`
to validate an input file before publishing.

### Reviewed TikTok and Vexere

Copy the source files into the existing Dagster input directory using the
relative paths below, or update the paths in Run Config. The reviewed TikTok
snapshot is checked against the cleaned export for video metrics, associations
and comments. Vexere route decisions retain the source row index and record
hash used to associate them with transport offers in Silver.

Use `import_bronze` or materialize `bronze_ingestion` with the following config
for TikTok:

```yaml
ops:
  bronze_importing:
    config:
      source: tiktok_reviewed
      snapshot: tiktok/tiktok_reviewed_v2.json
      cleaned_snapshot: tiktok/tiktok_cleaned.json
      ingest_date: "2026-11-29"
      execute_writes: false
```

Use a separate run for Vexere:

```yaml
ops:
  bronze_importing:
    config:
      source: vexere_route
      snapshot: vexere/vexere_route.json
      ingest_date: "2026-11-29"
      execute_writes: false
```

Set `ingest_date` to the ingestion date in `Asia/Ho_Chi_Minh` and keep it for
retries of that batch. Check `accepted_records`, `input_sha256` and, for TikTok,
`cleaned_sha256` in the dry-run metadata. Set `execute_writes: true` to publish.
The accepted manifests are under `bronze/_manifests/tiktok/` and
`bronze/_manifests/vexere/`. Check for `state: VERIFIED` and record types
`reviewed_video_snapshot` and `route_decision`, respectively. Rerun with the same
inputs to confirm `already_published` and `rows_updated: 0`.

For a TikTok batch with original crawl evidence, use `raw_snapshot` in place
of `cleaned_snapshot`. Its SHA-256 must match `metadata.source_sha256` in the
reviewed file. That batch publishes as `reviewed_video_v1`. Vexere transport
offers use `source: vexere` and publish as `transport_offer`.

## Tourism events ingestion

Copy the raw snapshot into the Dagster input folder:

```bash
install -D -m 0644 data/raw/tourism_events.json \
  data/dagster-observation-inputs/tourism_events/tourism_events.json
```

Use this run config in `import_bronze` or when materializing `bronze_ingestion`.
Set `ingest_date` to the intended ingestion date.

```yaml
ops:
  bronze_importing:
    config:
      source: tourism_events
      snapshot: tourism_events/tourism_events.json
      ingest_date: "2026-11-26"
      execute_writes: true
```

Bronze keeps one row per event with the original JSON payload and uses
`event_id` as the source record ID. The adapter requires event identity,
name, type, province, source, URL, valid start and end dates, and a crawl
timestamp with timezone. Duplicate event IDs in the same file reject the
snapshot. Optional fields such as `image_url` may be null.

The default bucket is `travel-lakehouse`. Parquet keys use
`bronze/tourism_events/ingest_date=<date>/batch_id=<batch_id>/part-*.parquet`.
The manifest is `bronze/_manifests/tourism_events/<batch_id>.json`.
The opt-in Dagster integration test accepts
`TLCN_TOURISM_EVENTS_TEST_SNAPSHOT` as a path relative to its fixture input mount.

## Google Trends ingestion (2020–2026)

To export all 64 existing cached series (5,312 observations) for one Dagster run:

```bash
uv run python -m travel_intelligence.ingestion.google_trends \
  --output data/google_trends_csv \
  --start 2020-01-01 --end 2026-11-25 \
  --cache-only \
  --csv-output data/dagster-observation-inputs/google_trends/google_trends.csv
```

The date range selects the original query window. Cache-only export fails on a
missing query and leaves the previous combined file available. Each row carries
the query metadata, collection timestamp, observation date and interest score.
Open `bronze_ingestion` or `import_bronze` and use:

```yaml
ops:
  bronze_importing:
    config:
      source: google_trends
      snapshot: google_trends/google_trends.csv
      ingest_date: "2026-11-26"
      execute_writes: true
```

In the default bucket `travel-lakehouse`, new Parquet objects use
`bronze/google_trends/ingest_date=<date>/batch_id=<batch_id>/part-*.parquet`.
The manifest is `bronze/_manifests/google_trends/<batch_id>.json`.
Existing manifests continue to point to the original Parquet keys, including
keys under `interest_over_time/`. The job validates the full CSV before writing
one Bronze batch per query. Reusing the same CSV skips previously committed
batches. After an interrupted write, rerun with its original `ingest_date`.
The summary includes `published_batches`, `skipped_batches`, and `rows_updated`.

The collector's `--snapshot-dir` option still exports per-query JSON snapshots,
which the same job accepts. For the opt-in Dagster integration test, mount
a small Trends CSV containing at least two queries alongside the other test
snapshots and set
`TLCN_GOOGLE_TRENDS_TEST_SNAPSHOT` to its path relative to the mounted directory.

To collect and write Bronze locally:

```bash
uv run python -m travel_intelligence.ingestion.google_trends --province 'Hà Nội'
```

The default destination list is `configs/geography/province_aliases.yaml`;
`province.yaml` is not present in this repository. This is the project's travel
geography list (including destinations such as Phú Quốc), not an administrative
province registry. Supply `--provinces path/to/province.yaml` for another list:
accepts `geographies: [{geo_id: ..., geo_name: ...}]`,
`provinces: [{id: ..., name: ...}]`, or a YAML list of names.
Omit `--province` to ingest every configured destination.

Defaults: keyword `du lịch {province}`, searches originating in Vietnam (`VN`),
web search, all categories, 2020-01-01 through min(2026-12-31, today).
Use `--keyword-template '{province}'` to search place names alone.
This measures interest in destination keywords, not searches from each province.
The entire time range is requested together; Google chooses the returned time
resolution. The CSV snapshot and Bronze payload store timestamps and interest
scores. No future observations or missing-series zeros are generated.

Each query writes a UTF-8 CSV under `data/google_trends/raw/`, with one row per
timeline point and columns for destination, keyword, search origin, category,
timezone, collection timestamp, UTC date and interest score. An existing JSON cache for the same query is reused
to create the CSV without a new Google Trends request. Source-aligned Bronze Parquet
and manifests use the existing Bronze writer under `data/google_trends/objects/`.
Reruns with the same query reuse that cache and publication is idempotent.
For a fresh collection of the same historical window, supply a new `--output`
directory; revised Google responses form a separate Bronze batch, not an overwrite.
Consumers must select the intended batch rather than sum repeated collections.

Add `--minio` to publish to an existing bucket using `MINIO_ENDPOINT`,
`MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, and `S3_BUCKET` from the environment.
To load the repo `.env`, run with `uv run --env-file .env python -m
travel_intelligence.ingestion.google_trends --minio`. No bucket is created.

Collection uses `pytrends==4.9.2` (`TrendReq(hl="vi-VN", tz=420)`),
with a 15-second interval between destination requests. `--max-retries 3`
allows three total attempts; `--retry-delay 60` waits 60 seconds between attempts
only for `TooManyRequestsError`. Initialization, `build_payload()` and
`interest_over_time()` are inside the retry block. Other errors stop immediately;
exhausted retries raise an error and retain previously completed destinations.
No sleep occurs after the last failed attempt. Install dependencies with `uv sync`.
Pytrends uses unofficial Google endpoints, which may change; real-source
collection is NOT VERIFIED. No proxy rotation or CAPTCHA bypass is used.
Google's official API alpha has a rolling five-year window, which cannot cover
all of 2020–2026: https://developers.google.com/search/apis/trends .
Scores are normalized 0–100 within each individual query window and cannot be
compared directly between independent destination requests; they are not search
counts: https://support.google.com/trends/answer/4365533 .


## Branch integration (2026-12-11)

Merged `feature/docker-env-pipeline` into `frontend` with the owner's explicit
Kafka/streaming exception. Streaming is optional through `WEATHER_DATABASE_URL`;
historical Weather/Trends retain their joint conformed selection and rollback.
Existing Events, transport and social release pins, five-Fact serving, and
repository instructions are retained. Incoming weather tests are reconciled with
the retained historical API contract. This merge does not publish a data release.

Verification on the combined tree:

```powershell
.venv/Scripts/python.exe -m pytest tests/unit/test_five_primary_facts.py tests/unit/test_five_fact_chart_sources.py tests/unit/test_weather_trends_cutover.py tests/unit/test_weather_api.py tests/unit/test_business_analytics.py tests/unit/test_analytics_v5_cutover.py tests/unit/test_api_tripadvisor_places.py tests/unit/test_foody_geography_api.py -q -p no:cacheprovider --tb=short
.venv/Scripts/python.exe -m ruff check src/travel_intelligence/api/config.py src/travel_intelligence/api/main.py src/travel_intelligence/api/routes/transport.py src/travel_intelligence/api/routes/trends.py src/travel_intelligence/api/routes/weather.py
# From frontend/:
npm.cmd test -- --reporter=dot
npm.cmd run build
```

Observed: 87 selected Python tests and 58 frontend tests passed; targeted Ruff
and frontend build passed. Test charts emitted zero-size container warnings;
the production build emitted a chunk-size warning. Docker, Kafka, Spark/Trino,
real-data ingestion and streaming end-to-end behavior are NOT VERIFIED by these
checks. Existing untracked data, logs and temporary outputs were left outside
commits. PRD and Architecture documents at the prescribed paths remain absent.
