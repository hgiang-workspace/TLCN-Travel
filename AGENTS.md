# AGENTS.md — TLCN Travel Intelligence Platform

Instructions for Codex working in this **new repository**. Applies from the repository root. More specific nested `AGENTS.md` files may add constraints but must not override approved architecture.

## 1. Mission

Build an end-to-end **Vietnam Travel Intelligence Platform** with two product experiences:
- **Market Intelligence (B2B):** trends, sentiment/ABSA, comparisons, coverage/freshness, drill-down to evidence.
- **Experience Intelligence (B2C):** geographic/domain-aware keyword and semantic discovery, entity details, aspect insights and source evidence.

Domains: **Destinations, Accommodation, Food & Dining, Transportation**. Geography is nationwide with tiered coverage; never represent missing data as comprehensive coverage.

MVP excludes booking/payment, real-time price or availability, itinerary planning, forecasting, personalization and chatbot/RAG.

## 2. Authoritative documents and precedence

Before a task, read only the relevant sections of:
1. `docs/prd/PRD_v1.1_Travel_Intelligence_Platform.md` — product requirements and acceptance criteria.
2. `docs/architecture/Architecture_Design_v1.0_Travel_Intelligence_Platform.md` — approved system architecture and ADRs.
3. `docs/specifications/` — specifications relevant to the task (for G01, `TS-01_Lakehouse_Integration_Specification_v1.0.md`).
4. `docs/tasks/` — the current approved task contract, if present.

These are **target paths**, not proof that files exist. If missing, report it; do not fabricate or silently substitute requirements. Explicit user instructions can refine task scope but architectural conflicts must be surfaced for approval. Do not treat speculative notes as approved decisions.

### Conflict Escalation & Stop Policy

If you encounter version incompatibilities, dependency conflicts, schema mismatches, or issues requiring architectural or data contract changes:

1. **STOP immediately.** Do not independently resolve conflicts by changing versions, schemas, dependencies, or architecture.
2. Do not perform repeated trial-and-error debugging, extensive research, or introduce workarounds without approval.
3. Report the conflict, root cause (if known), affected components, supporting evidence, and 2–3 possible resolution options with trade-offs.
4. Clearly distinguish verified facts from assumptions.
5. **WAIT for explicit user approval** before making changes or continuing the affected task.

Never prioritize task completion over architectural consistency or user-approved decisions.

## 3. Locked architecture (ADR-01 to ADR-09)

| ADR | Decision |
| --- | --- |
| 01 | Batch-first ingestion and incremental processing; no Kafka/streaming in MVP. |
| 02 | Bronze: source-aligned Parquet; Silver/Gold: Apache Iceberg. |
| 03 | Shared core canonical entities plus domain-specific models. |
| 04 | Balanced canonical model with controlled source-specific extensions. |
| 05 | Gold Iceberg as analytical source of truth; specialized analytics and search serving. |
| 06 | Qdrant for dense/sparse hybrid retrieval and payload filtering. |
| 07 | MinIO + Dagster + Spark + Iceberg + Trino. |
| 08 | Iceberg JDBC Catalog backed by PostgreSQL; **Spark–Trino compatibility remains an integration gate**. |
| 09 | FastAPI modular-monolith backend + Streamlit B2B/B2C application. |

MVP deployment: **single-host Docker Compose**. Do not introduce Kubernetes, Kafka, microservices, an alternate catalog, React/Next.js, or extra databases without explicit approval.

## 4. Working protocol — one task, one verifiable increment

1. **Understand:** inspect current repo state and the relevant approved docs; identify dependencies, assumptions, and task boundaries.
2. **Plan:** state a short implementation plan, touched paths, tests and risks. For nontrivial or ambiguous changes, seek approval before proceeding.
3. **Implement:** make the smallest cohesive change that satisfies the approved task. Avoid unrelated refactors or speculative scaffolding.
4. **Verify:** run targeted tests, lint/type checks and integration checks where feasible; record exact commands and outcomes.
5. **Report:** summarize changes, evidence, limitations, blockers, and the next safe step. Stop at the task boundary.

Never claim a service, pipeline or feature works merely because files were written or containers started. If tests cannot run, report **NOT VERIFIED** with the reason.

Prefer one task per branch/PR; use clear task-scoped commit messages. Do not merge, force-push or rewrite history without instruction.

## 5. Task readiness and change control

A coding task should define: **goal, in-scope/out-of-scope, inputs/outputs, acceptance criteria, validation commands and safety constraints**. If essential details are absent, propose the smallest safe plan and ask for a decision rather than inventing an architecture.

- Do not independently change ADRs, schemas/contracts consumed by other modules, data release semantics, or technology choices.
- Dependency versions must be pinned after compatibility checks; do not guess a Spark/Iceberg/Trino/JDBC/S3 combination.
- No production-like ingestion or broad migration before its task/specification is approved.
- Prefer reproducible configuration and minimal dependencies over complex abstractions.

## 6. Repository conventions

Target layout; **create directories only when a task needs them**:

```text
AGENTS.md
README.md
pyproject.toml
.env.example
docs/{prd,architecture,specifications,decisions,tasks}/
src/travel_intelligence/{ingestion,processing,intelligence,indexing,api,common}/
apps/streamlit/
orchestration/dagster/
infra/{compose,spark,trino}/
tests/{unit,integration,e2e}/
scripts/
```

- Python project: `uv`, `src/` package layout, `ruff`, `pytest`; do not add dependencies unrelated to the active task.
- Use typed, testable functions and explicit interfaces. Keep configuration in environment variables or documented config; commit `.env.example`, **never `.env` or secrets**.
- Prefer a single reusable implementation for shared domain logic; avoid duplicated crawler, processing and API utilities.
- Keep README and relevant contracts in sync with verified behavior. Document commands that were actually tested.

## 7. Component boundaries

- **Python connectors:** collect data from permitted sources, respect access policies/rate limits, preserve source IDs, timestamps, URLs, provenance and batch IDs. Do not bypass anti-bot/authentication restrictions.
- **MinIO/Bronze:** source-aligned Parquet batches, append-oriented provenance; optional original objects when required.
- **Spark/Silver:** validation, deduplication, normalization, geo/entity mapping; uncertain matches remain unresolved.
- **Spark/Gold:** reproducible analytics and experience projections derived from Silver.
- **NLP/ABSA/embeddings:** batch enrichment; not on every interactive request. Ordinary Python is acceptable where Spark offers no benefit.
- **Iceberg Catalog:** PostgreSQL stores catalog state/pointers; Iceberg metadata/data files reside in MinIO. Trino must use its **Iceberg connector configured for JDBC catalog**, not a generic PostgreSQL connector.
- **Trino:** constrained analytics over published Gold data.
- **Qdrant:** versioned dense/sparse entity and evidence indexes; not an OLAP warehouse.
- **FastAPI:** validation, business logic, query orchestration, evidence and data status.
- **Streamlit:** presentation layer calling FastAPI; no direct Trino/Qdrant/PostgreSQL queries.
- **Dagster:** batch dependencies, schedules, retries and publication; not interactive serving.

Maintain stable canonical entity identifiers and traceability to source evidence. Reviews can reference multiple entities.

## 8. Data correctness and release safety

- Validate source schema, required fields, batch identifiers and lineage at ingestion boundaries.
- Preserve missing/unknown values; never fabricate sentiment, entity matches, geographic coverage or source evidence.
- Design incremental jobs to be rerunnable/idempotent where applicable; avoid silent duplicate publication.
- Gold snapshots and Qdrant index versions must be published as a **consistent product release**. On failure, keep the last known good release visible.
- Treat sample/mock data as tests only, explicitly labeled; real-data acceptance must not be claimed from mocks.

## 9. Legacy repository policy

The **old repository is a reference**, not the implementation baseline. Do not bulk-copy or automatically convert old scripts. During an approved migration task:
1. Inspect the working crawler/processor and its actual dependencies and outputs.
2. Preserve proven collection/parsing logic when practical.
3. Adapt interfaces for batch manifests, provenance, Bronze Parquet/MinIO and downstream contracts.
4. Add regression tests using permitted fixtures and compare behavior before/after.
5. Keep the old repository unchanged unless the user explicitly authorizes edits.

Do not assume that all Python processing must be rewritten in PySpark.

## 10. Infrastructure and safety

- No destructive Docker volume removal, database reset, mass deletion, credential rotation, or `git reset --hard` without explicit approval.
- Inspect existing files and services before changing them; do not overwrite user work.
- Avoid privileged containers, unnecessary public ports and hardcoded credentials.
- Keep service data in persistent volumes where required; use health checks and explicit startup dependencies where useful.
- If network/package installation is unavailable, explain the limitation instead of asserting success.

## 11. Validation gates and Definition of Done

**G01 (Lakehouse foundation):** Spark creates/reads/writes/updates an Iceberg table through JDBC Catalog backed by PostgreSQL, MinIO stores its files, Trino discovers and reads the same committed table, and state persists after restart. Exact engine versions and dependencies must be validated first.

For every task, Definition of Done requires:
- Changes remain within approved scope and architecture.
- Relevant automated tests and quality checks pass, or failures are reported precisely.
- Integration claims include reproducible commands and observed outputs.
- Documentation/contracts reflect implemented behavior.
- No secrets, destructive side effects or unapproved dependencies are introduced.

Suggested verification for Python bootstrap (once configured): `uv sync`, `uv run ruff check .`, `uv run pytest`, and a package import smoke test. Do not claim these passed until executed.

## 12. Initial execution order

- **TASK-000 — Repository Bootstrap:** minimal Python `src/` project, `uv`, `ruff`, `pytest`, README, `.gitignore`, `.env.example`, package smoke test and documentation folders. **No business logic, legacy migration or full Compose stack.**
- **TS-01.1 — Compatibility validation:** choose and pin verified Spark/Iceberg/Trino/PostgreSQL JDBC/S3 dependencies.
- **G01 tasks:** MinIO/PostgreSQL foundation → Spark/Iceberg write → Trino read → persistence/update integration test.
- **First vertical slice:** migrate **one** working real-data connector → Bronze → Silver → Gold → Trino; then add Dagster orchestration.
- Later: intelligence enrichment → Qdrant → FastAPI → Streamlit → additional domains/sources → product E2E.

Task ordering can be adjusted only with an explicit dependency and acceptance rationale.

## 13. Required completion report

Use this structure at the end of each Codex task:

```text
Task: <ID and title>
Status: PASS | PARTIAL | BLOCKED | NOT VERIFIED
Changed files: <paths and purpose>
Implementation summary: <what was actually done>
Verification: <exact commands + observed results>
Architecture/contract impact: <none or details>
Risks and blockers: <explicit list or none>
Next proposed task: <one bounded step>
```

When blocked, stop safely and request the missing decision. Never silently expand scope to make a task appear complete.
