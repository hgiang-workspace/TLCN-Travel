# Du lịch Việt Nam

Existing React/TypeScript/Vite frontend with two product pages:

- `/market`: **Phân tích du lịch**, with tabs **Xu hướng du lịch**,
  **Sự kiện & mạng xã hội**, and **Dịch vụ & di chuyển**.
- `/semantic-search`: **Tìm kiếm ngữ nghĩa**, with review/aspect results grouped
  by place and links to their original TripAdvisor source.

The root and retired/unknown routes redirect to `/market`. The old Overview,
keyword Explore and Place/Compare pages have been removed. Navigation has only
the two retained experiences. Default analysis tab is Tourism Trends.

The browser reads FastAPI only; it does not query Trino, Iceberg, MinIO or
Qdrant directly. Backend services, data pipelines and published releases are
unchanged by this presentation cleanup. Required unavailable/error states and
source evidence stay visible. Longer metric/scope explanations are in closed
**Thông tin dữ liệu** disclosures instead of repeated dashboard paragraphs.

## Run locally

With the existing API available on port 8000 and dependencies already installed:

```powershell
npm --prefix frontend run dev
```

`VITE_API_BASE_URL` defaults to `http://localhost:8000` and must use a browser-
reachable host URL. API CORS must allow the frontend origin (default port 5173).
Semantic search uses the API's existing readiness/model-compatibility gate.

## Owner-run verification

```powershell
npm --prefix frontend run test
npm --prefix frontend run build
```

Tests/builds and Docker runs are owner-operated. Static source checks alone do
not establish browser or live API correctness. See the task report in
`docs/tasks/UI_Cleanup_2026-11-29.md` for the precise cleanup inventory.

## Refresh the existing Compose frontend

From the repository root with the API/lakehouse already running:

```powershell
docker compose --env-file .env `
  -f infra/compose/compose.lakehouse.yaml `
  -f infra/compose/compose.app.yaml `
  up -d --build --no-deps frontend
```

Open `http://localhost:5173` and refresh cached assets. No data recollection or
Silver/Gold rebuild is needed for this UI change.
