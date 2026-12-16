# Du lịch Việt Nam

The B2C prototype now adds `/saved`, `/trips` and `/trips/:id`, a map-led mock
Explore experience and shared local Saved/Trips state. Enable explicitly with
`VITE_USE_MOCK_DATA=true`. See [B2C_UI.md](./B2C_UI.md) for setup, data isolation,
legacy Saved migration, behavior and validation. The notes below describe the
previous/API-backed interfaces; mock mode uses the new linked catalog.

The Travel Planner extension adds dates, pace/status, local trip CRUD, timed
day timelines and a rule-based suggestion engine. See [TRAVEL_PLANNER.md](./TRAVEL_PLANNER.md)
for rules, compatibility and verification; the province SVG is not a road map.

## Previous UI notes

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

## Bản đồ đường phố local tại /explore

Chế độ Đường phố dùng MapLibre GL JS và PMTiles. Tìm địa danh OSM để di chuyển bản đồ. Chọn điểm xanh để xem tên. Chế độ Tỉnh thành giữ bộ lọc theo ranh giới 2020. Điểm OSM độc lập với kết quả Foody và TripAdvisor. Không suy ra tọa độ từ tên quán.

Dữ liệu nguồn là data/raw/osm/vietnam-261213.osm.pbf. Từ thư mục gốc, chạy các lệnh sau trên máy mới có Docker Desktop và file nguồn.

```powershell
.\scripts\osm\build_street_map.ps1
docker compose --env-file .env -f infra/compose/compose.lakehouse.yaml -f infra/compose/compose.app.yaml up -d --build --no-deps --wait frontend
curl.exe -sS -r 0-126 -D - -o NUL http://localhost:5173/maps/vietnam.pmtiles
```

Lệnh cuối cần trả 206 và Content-Range. Script dùng lại data/processed/osm/vietnam.pmtiles nếu có, từ chối ghi đè bản đã cài. File public/maps/vietnam.pmtiles không lưu trong Git. Khi thay extract cần tạo lại cả danh sách địa danh. Bản đồ cần WebGL2. Các chức năng truy vấn của ứng dụng vẫn cần API.

- Đường, điểm, nhãn và centers.json lấy từ [OpenStreetMap](https://www.openstreetmap.org/copyright), ODbL. Danh sách địa danh lấy node place thuộc city, town, province hoặc state có tọa độ hợp lệ và tên, ưu tiên name:vi. Phạm vi theo file PBF, có thể có điểm lân cận biên giới.
- Tilemaker 3.2.0 dùng cấu hình mặc định của image. Không có shapefile bổ sung của Tilemaker. Nền biển ocean.json lấy từ [Natural Earth 1:10m](https://github.com/nvkelso/natural-earth-vector/blob/master/geojson/ne_10m_ocean.geojson), cắt tại [100,5,120,26] và giản lược 0,001 độ. Đường bờ chỉ mang tính minh họa.
- Glyph [Noto Sans Regular](https://github.com/protomaps/basemaps-assets/tree/main/fonts/Noto%20Sans%20Regular) được lưu kèm giấy phép SIL OFL trong public/maps/noto. Phạm vi glyph ưu tiên chữ Latin và tiếng Việt.
