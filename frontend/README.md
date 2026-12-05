# Du lịch Việt Nam

Existing React/TypeScript/Vite frontend with three product pages:

The shared shell uses a forest-green sidebar, warm ivory content surfaces and
subtle decorative scenery across all three pages. Analysis has a dedicated
editorial hero and numbered category tabs. Motion controls are available on
each page; operating-system reduced-motion preferences are respected. These
presentation changes do not fix or hide API errors.

- `/explore`: **Khám phá Việt Nam**, the default landing page. Map-first UI
  preview with searchable/clickable historical province boundaries, domain tabs,
  zoom controls and animated CSS/SVG nature scenes. No place, ABSA or coverage
  data is connected on this page. Map colors are decorative. The local boundary
  asset represents 63 provinces in 2020, not current administrative geography.
  Motion can be disabled and respects `prefers-reduced-motion`.
  The explorer shell also includes decorative mountains, wind-swaying trees,
  shore waves, mist and falling leaves behind the page and below the sidebar
  navigation. These layers ignore pointer events and share the motion toggle.

- `/market`: **Phân tích du lịch**, with tabs **Xu hướng du lịch**,
  **Sự kiện & mạng xã hội**, and **Dịch vụ & di chuyển**.
- `/semantic-search`: **Tìm kiếm ngữ nghĩa**, with review/aspect results grouped
  by place and links to their original TripAdvisor source.

The root redirects to `/explore`; retired/unknown routes redirect to `/market`. The old Overview,
keyword Explore and Place/Compare pages have been removed. Navigation has only
the discovery, analysis and semantic search experiences. Default analysis tab is Tourism Trends.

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
