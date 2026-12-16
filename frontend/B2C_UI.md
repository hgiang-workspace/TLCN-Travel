# B2C UI prototype — 2026-12-14

The owner approved frontend mock data and basic personal itineraries for this
increment. React, TypeScript, Tailwind, dependencies, backend APIs, Lakehouse,
Docker configuration and B2B are unchanged. The root AGENTS.md and relevant
existing Explore/map task notes were read; the canonical PRD/architecture paths
named in AGENTS.md are still absent.

## Run the prototype

Open the running frontend at [localhost:5173](http://localhost:5173/explore).
For a standalone Vite run only when port 5173 is free, from `frontend/` in PowerShell:

```powershell
$env:VITE_USE_MOCK_DATA = 'true'
npm run dev -- --host localhost --port 5173 --strictPort
```

Open `http://localhost:5173/explore`. The flag must be exactly `true` to enable
mock mode. It is a Vite frontend environment variable: restart the dev server
or rebuild after changing it. `frontend/.env.example` documents both settings;
no `.env` file or backend/Docker environment was edited by this task.

For the existing API-backed experience:

```powershell
$env:VITE_USE_MOCK_DATA = 'false'
npm run dev -- --host localhost --port 5173 --strictPort
```

Use only one frontend server at a time. Rebuild the Compose frontend after
source changes when running the container image.

## Routes and data

### Vexere routes

Open `/explore?category=transport` or select **Di chuyển**. This panel combines
the published transport dashboard with separate public Vexere route listings
in both modes, independently of the sample place catalog. This is a directory
of routes from Hồ Chí Minh, not a claim of nationwide coverage. The map filters
by destination using its original 63-province boundaries. Search also matches
province names and available station or airport names. Each published offer
retains its own price and departure information. Operator-level reference
listings are displayed separately. Results are paginated four per page.
These are historical observations. Missing photos use mode icons.

Run `python -X utf8 -m scripts.ingestion.export_vexere_fares` from the repository
root after refreshing the directories. This writes `frontend/public/vexere_fares.json`
using the route-specific fare tables. Pass `--offline` to only regenerate
`frontend/public/vexere_departures.json` from the published offer archive.
The app uses these departures while the transport API is loading or unavailable.
An API response supersedes that saved list and uses the matching offer IDs for times.

From the repository root, with the local API on port 8000 and the existing
ingestion dependencies installed, run `python -X utf8 scripts/ingestion/export_vexere_media.py`.
The exporter reads canonical undated public bus pages, matches exact operator
names, and stores URLs and ratings in `frontend/public/vexere_media.json`.
Archived HTML may fill missing pictures only. Image files remain on Vexere's
CDN. Province filters use the existing geography tables and explicit province
slugs on matching route URLs. Unmapped cities remain searchable nationwide.

From the repository root, refresh the supplemental reference listings with
`python -X utf8 -m scripts.ingestion.export_vexere_routes bus` and
`python -X utf8 -m scripts.ingestion.export_vexere_routes rail-air`.
The outputs are `frontend/public/vexere_bus.json` and
`frontend/public/vexere_rail_air.json`. Train entries require station pairs
and a train number. Flight entries use named airlines on route-specific pages
or the archived direct-flight cards with explicit matching airport codes.
Routes without evidence are omitted. Côn Đảo uses the historical Bà Rịa -
Vũng Tàu mapping from [ACV’s 2019 report, page 15](https://acv.vn/uploads/main/users/068ad20ed7cde3007891/documents/Quan%20h%E1%BB%87%20c%E1%BB%95%20%C4%91%C3%B4ng/B%C3%A1o%20c%C3%A1o%20t%C3%A0i%20ch%C3%ADnh/2020/BCTC%202019/BCTC%20T%E1%BB%95ng%20h%E1%BB%A3p%202019-compressed.pdf#page=15).
The supplementary files do not modify the published Gold data or B2B metrics.

### Other routes

- `/explore`: original preference search, Vietnam map and results layout.
  Mock mode keeps the original introductory examples and searches locally.
- `/explore?places=1`: in mock mode, independent scrolling discovery sidebar (35%) and
  existing historical Vietnam province map (65%) on desktop, stacked on mobile.
  Province selection highlights/zooms the same shape and updates its cover,
  weather, places and events. Unsupported provinces show an empty state.
- `/saved`: dedicated grid (four/two/one columns), province/category/name
  filters, multi-selection and a floating create-trip action.
- `/trips`: persistent itineraries, including three sample trips in mock mode.
- `/trips/:id`: edit name/date, add days (up to 14), add saved places, change
  stop order/day, remove stops and edit notes. See TRAVEL_PLANNER.md for
  manual and suggested itineraries.
- `/semantic-search`: original status/query/result logic remains in production,
  now with shared save buttons. In mock mode the route uses local catalog text
  search with a demonstration badge; it does not call the real semantic API or
  claim that mock search ran embeddings.
- `/market`: the analytics content retains its controls and uses the shared
  Explore navigation. Desktop and mobile show Explore, Saved, Trips and
  Market on all pages. Advanced search is linked from Explore and keeps
  Explore selected. Trip details keep Trips selected.
  The loopback Vite dev server in either mode proxies `/api/` to the local API on port
  8000 when the configured target is localhost or 127.0.0.1 on that port.
  Analytics still uses real data. Navigation intent preloads trends and
  weather lookups. Repeated visits reuse fresh analytics queries for five
  minutes. Production builds keep their configured API base URL.
- Existing `/explore?saved=1` links redirect to `/saved`.

`src/types/travel.ts` owns frontend-only types. `src/mocks/travel.ts` contains
30 stable place IDs across Đà Nẵng/Lâm Đồng/An Giang (10 each), six linked
events, 21 weather entries (seven per province), 150 reviews (five per place)
and three sample itineraries. `services/travelService.ts` gates access to that
catalog. Production never falls back to mock catalog data. Existing semantic
and Foody API adapters are retained; unknown geography, category and ratings
are not inferred from similarity scores or review text.

The map asset remains `/maps/vietnam-63-hdx-2020.json`, with the original 2020
boundaries and attribution. Its shape/bounds interface does not provide a
latitude/longitude projection, so this increment does not fabricate individual
place markers. Province highlight and zoom are supported. Existing Đà Lạt
photos are reused where appropriate. Missing photos use a bundled illustration
and then an accessible missing-image state if the illustration also fails.
All synthetic ratings, review sentiments, events, weather and fictional business
names belong to the explicitly marked demonstration dataset.

## Saved/trip storage

`state/travelStore.ts` is an external React store using `useSyncExternalStore`.
It updates mounted views immediately and listens for cross-tab storage changes.
Saved places deduplicate by their stable source ID, scoped by data mode.

- Mock key: `travel-intelligence:mock:travel:v1`.
- Production key: `travel-intelligence:production:travel:v1`.
- Legacy source: `travel-explorer-saved-places` is kept unchanged.

On first access to each mode, valid legacy records are migrated by their
explicit `demo` flag. Two known legacy demo IDs have explicit aliases to the
corresponding mock catalog places. Other real IDs are preserved. Migration
deduplicates identities and preserves available source links/images/tags. It
does not run again after an unsave, so refresh does not resurrect removed items.
Corrupt new-format storage is retained in a `:recovery` copy before replacement.
If persistence is blocked, the current tab retains its state and shows a short
storage warning. Mock sample trips seed once and are not seeded in production.

Trip stops retain a place snapshot; unsaving a place does not silently erase an
itinerary stop. Saved status still updates inside any open detail drawer.
State is local to the browser origin. Migration occurs on the origin where the
old Saved key exists; the prototype does not copy private browser data between
origins or add account synchronization.

## Validation

Commands from `frontend/`:

```powershell
npm run build
npm run lint
npm test -- --maxWorkers=1
```

Observed: build PASS, lint PASS, all 94 tests across 24 files PASS. The existing
whole-app bundle-size advisory remains; no unrelated bundle refactor was made.
The earlier frontend mock preview returned HTTP 200 for all six routes
above (including a direct sample-trip URL). These SPA fallback responses are
availability checks; component tests verify route behavior and data interaction.

Tests cover relational mock integrity, mode isolation, no production demo
fallback, legacy migration and retention, refresh, duplicate IDs, broken
storage/images, province selection/zoom, categories/events, source API
preservation, cross-screen production save synchronization, multi-select trip
creation, sample seeding and stop/day/note edits. No existing test was removed.
The single-worker flag avoids the host's previously observed parallel test
timeouts; no test timeout or dependency version is changed.

Visual browser acceptance remains NOT VERIFIED: browser initialization returned
`failed to write kernel assets`. HTTP/dev-server checks and component tests
do not prove desktop/mobile rendering. Review those views before visual sign-off.
