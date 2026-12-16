# Du lịch Việt Nam

Existing React/TypeScript/Vite frontend with three product pages:

The shared shell uses a forest-green sidebar, warm ivory content surfaces and
subtle decorative scenery across all three pages. Analysis has a dedicated
editorial hero and numbered category tabs. Motion controls are available on
each page; operating-system reduced-motion preferences are respected. These
presentation changes do not fix or hide API errors.

- `/explore`: **Khám phá Việt Nam**, the default landing page. Map-first UI
  preview with searchable/clickable historical province boundaries, domain tabs,
  zoom controls and animated CSS/SVG nature scenes. The default catalogue uses the merged place API, with source photos and
  global photo/comment priority before pagination. ABSA remains in review mode. Map colors are decorative. The local boundary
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


## Bản đồ đường phố và công cụ PBF (tích hợp origin/frontend)

Phần bản đồ lấy từ `origin/frontend` commit `77a49f0`: MapLibre GL JS 5.6.2,
PMTiles 4.3.0, style đường phố, nền biển, glyph và các script khảo sát/trích xuất
OSM. Luồng hiển thị chính là **PBF → Tilemaker → PMTiles → MapLibre**.
Các Parquet đường/cảnh quan là đầu ra bổ trợ, không phải đầu vào của Tilemaker.

Chọn **Đường phố** trên `/explore` để xem đường, nước, công viên, tòa nhà và POI.
**Tỉnh thành** giữ bộ chọn tỉnh theo ranh giới 2020. Chọn tỉnh ở dropdown vẫn
lọc API địa điểm và chuyển camera nếu có địa danh tương ứng trong PBF. Tìm địa
danh trong bản đồ chỉ chuyển camera, không thay bộ lọc danh sách. POI từ tile
OSM độc lập với `place` hợp nhất; không tự gán tọa độ cho TripAdvisor/Booking.
Ảnh, ưu tiên ảnh/comment, card chỉ tên và các API hiện có được giữ nguyên.

### Dựng bản đồ trên Fedora

Chạy từ repository root, dùng PBF local đã có; không tải lại và không nạp lại
Bronze/Silver/Iceberg. Python environment hiện tại cần Pyosmium, Docker cần hoạt
động. Image Tilemaker được ghim digest như phiên bản teammate đã dùng.

```bash
.venv/bin/python scripts/osm/build_street_map.py \
  --pbf data/raw/vietnam-261213.osm.pbf --threads 2
```

Mặc định giới hạn 3500 MiB RAM, cache node/way trên đĩa và tắt network trong
container xử lý. Có thể thay bằng `--memory` và `--threads`. Chỉ mount file
PBF read-only và thư mục tạm đầu ra; không mount các kho raw khác. Ctrl+C dừng
container riêng của lượt dựng. Không cần database/service mới.

Đầu ra:

- `data/processed/osm/vietnam.pmtiles`: archive bản đồ.
- `data/processed/osm/vietnam.pmtiles.json`: biên nhận local gồm SHA256 PBF,
  digest Tilemaker, version logic và các địa danh của snapshot để kiểm tra cache.
- `frontend/public/maps/vietnam.pmtiles`: file phục vụ UI (hard link nếu được).
- `frontend/public/maps/centers.json`: các node city/town/province/state có tên
  và tọa độ hợp lệ; ưu tiên `name:vi`, giữ WGS84 longitude/latitude.

Chạy lại cùng nguồn tái sử dụng archive, không ghi đè bản đồ khác. Cache phải
có header PMTiles v3 và biên nhận khớp PBF/image/version. Khi đổi PBF dùng một
`--archive` và `--target` mới để giữ snapshot trước. File PMTiles và cache trong
`data/` không được commit Git; trên máy mới cần dựng hoặc chuyển cả archive và
biên nhận từ máy đã dựng. Đây là cache local của bản đồ, không phải manifest
Bronze hay version mới của các bảng Iceberg.

PowerShell cũng gọi cùng builder:

```powershell
.\scripts\osm\build_street_map.ps1 -Pbf data/raw/vietnam-261213.osm.pbf
# Nếu PBF vẫn nằm ở đường dẫn máy teammate:
.\scripts\osm\build_street_map.ps1 -Pbf data/raw/osm/vietnam-261213.osm.pbf
```

Sau khi có archive, build/recreate **frontend** bằng đúng bộ Compose hiện đang
chạy của máy. Dockerfile frontend hiện có đưa file trong public vào image;
không cần restart API hoặc các dịch vụ dữ liệu. Kiểm tra Range trên cổng UI:

```bash
curl -sS -r 0-126 -D - -o /dev/null http://localhost:5173/maps/vietnam.pmtiles
```

Kết quả cần là `206 Partial Content` và `Content-Range`, không phải trang HTML.
Mở `/explore`, chuyển Đường phố, tìm Hà Nội/Đà Lạt, zoom và bấm POI. Bản đồ cần
WebGL2; nếu trình duyệt không hỗ trợ, trạng thái lỗi cho phép chuyển Tỉnh thành.

### Công cụ khảo sát và Parquet của teammate

```bash
.venv/bin/python scripts/osm/inspect_osm.py --pbf data/raw/vietnam-261213.osm.pbf
.venv/bin/python scripts/osm/extract_roads.py --pbf data/raw/vietnam-261213.osm.pbf
.venv/bin/python scripts/osm/check_roads.py
.venv/bin/python scripts/osm/extract_landscape.py --pbf data/raw/vietnam-261213.osm.pbf
# Dùng --full cho extract_roads.py/extract_landscape.py để lấy toàn bộ.
# Dùng --output-dir để ghi vào thư mục khác, không ghi đè đầu ra đã tồn tại.
```

Mặc định roads tạo 10.000 dòng mẫu; landscape giới hạn 1.000 geometry mỗi lớp.
Hai extractor dùng batch PyArrow, giữ WKB/WGS84 và cache tọa độ Pyosmium;
check_roads đọc theo batch thay vì nạp toàn bộ Parquet vào RAM. Chưa chuyển
những Parquet này vào Lakehouse hoặc đăng ký asset/job mới.

Attribution: © OpenStreetMap contributors / Geofabrik, ODbL. Nền biển là
Natural Earth 1:10m (cắt [100,5,120,26], giản lược 0,001 độ); không đại diện
ranh giới hành chính hoặc đường bờ chính xác. Glyph Noto đi kèm SIL OFL tại
`public/maps/noto/LICENSE.txt`. Image Tilemaker dùng cấu hình mặc định, không
thêm shapefile; các lớp không có trong extract vẫn để trống.


Kiểm chứng tích hợp ngày 16/12/2026: đã dựng PMTiles 336.844.789 byte, header v3,
130.835 tile (99.431 tile entry), zoom 0–14 và 16 lớp vector; xuất 1.454 địa
danh, kiểm tra lại bằng bộ lọc native Pyosmium cho cùng kết quả. Chạy lại cùng
PBF trả `already_present`, dùng lại archive và biên nhận. Range request trả 206.
Frontend build, scoped ESLint/Ruff và 23 kiểm thử Explore/OSM/App qua.
Chrome thực tế đã render Hà Nội, Đà Lạt, Đà Nẵng, lọc province qua API thật,
đổi qua lại bản đồ và kiểm tra mobile; không có lỗi JavaScript. MapLibre chờ
idle để báo sẵn sàng sau khi render. POI trên tile vẫn độc lập với danh sách
place hợp nhất. Các công cụ Parquet đã kiểm tra CLI `--help`; chưa chạy
`--full` cho roads/landscape. PowerShell wrapper chưa chạy trên Windows.
