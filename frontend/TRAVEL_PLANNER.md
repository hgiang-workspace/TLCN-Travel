# Travel Planner — 2026-12-14

Scope: extend the already approved B2C mock prototype with local itinerary
management and a deterministic TypeScript suggestion engine. Root AGENTS.md
and the existing frontend were inspected first. The canonical PRD/architecture
paths remain absent; the owner's explicit planner request authorizes this
frontend increment. No backend/API/Lakehouse/Docker/B2B changes or new dependencies.

## Product behavior

- `/trips`: province cover, name, start/end dates, day/place counts and an
  explicit draft/planned/completed status. Create, edit, duplicate and delete;
  deletion requires confirmation and never deletes Saved records.
- Create/edit modal: name, province, inclusive date range (1–14 days), Saved
  selection, pace, manual/suggested arrangement and optional events at selected
  places. Reject invalid/reversed dates, mixed provinces and mixed data modes.
  Selected out-of-province records remain visible for correction; they are not
  silently dropped. An unknown production province stays explicitly unknown.
- `/trips/:id`: 45/55 desktop timeline/map split, responsive stacking, day tabs,
  exact-date weather or a missing-weather state, times, durations, thumbnails,
  notes and per-stop editing/removal/reorder/day movement. Fixed events cannot
  be moved to a different date or have their source hours rewritten.
- Unassigned places remain visible with reasons and can be manually assigned to
  a suitable day. Changing a date range retains removed-day stops in this pool.
- Manual time edits must be valid same-day intervals and must not overlap.
  Reorder/day movement reflows flexible stops around fixed events; any stops
  that cannot fit remain unassigned rather than disappearing.

## Engine rules and limits

`src/services/itineraryEngine.ts` is pure and deterministic. It never fetches
data or modifies its input. It deduplicates place IDs, validates province/mode,
builds actual calendar dates and reserves selected events on their exact source
date/time. Events lacking a date within the trip, time or duration are not
guessed into the timeline. Conflicting events become unassigned.

Pace suggestions target up to 3/5/7 stops a day (relaxed/balanced/discovery),
balanced across remaining days. Within feasible time slots, nearby coordinate
clusters and nearest-neighbor selection reduce straight-line jumps. Rain on the
matching province/date favors explicitly indoor places. Restaurants use planning
meal windows (08:00–10:00, 11:30–14:00, 18:00–20:30). Automatic flexible visits
use 08:00–20:30 with a 30-minute planning break; fixed events retain their own
same-day hours. Manual edits may use other same-day hours. No travel-time model,
opening-hours verification, road routing, booking or real weather forecast is
provided. These are planning heuristics, not a globally optimal itinerary.

Missing coordinates do not become zero and are not inferred from names. Known
coordinates use Haversine kilometres; unknown positions fall back to stable
selection order with a warning in Info. The UI explicitly says **đường chim bay**,
never road distance or driving time. Invalid coordinates are rejected by the
distance function. Only the supplied selected places/events may enter a plan.

Mock data now has illustrative coordinates, indoor flags, suggested durations
and event hours. These values are fixtures, not verified navigation data. They
remain behind `VITE_USE_MOCK_DATA=true`; production places are not supplemented
with guessed attributes. Existing source IDs and mode-separated storage remain.

The existing province SVG has shape bounds but no verified lat/lon projection.
It remains a province map, read-only in trip detail; the timeline is numbered.
No misleading numbered place markers or fabricated road routes are drawn.

## Storage compatibility

`types/travel.ts` adds optional planner fields to v1 trips/stops. Existing keys,
legacy Saved retention, source place IDs and local-storage recovery behavior
are unchanged. Old trips remain readable; missing times receive a display-time
planning default until edited. Their end date can be derived from start date
and day count. No old trip is overwritten by sample seeding.

Trip creation and editing use `saveConfiguredTrip`. Duplication deep-copies
trip/day/stop IDs while retaining source place IDs, images and notes; deletion
affects only the selected trip. Stop snapshots are independent of Saved, so
unsaving a place leaves the itinerary intact. Unassigned event metadata/notes
survive manual assignment and suggestion regeneration. Suggestions can be
adjusted afterwards. State is local to the browser origin with no accounts.

## Verification

From `frontend/`:

```powershell
npm run build
npm run lint
npm test -- --maxWorkers=1
```

Coverage includes Haversine symmetry/zero/missing data, calendar/leap-day and
range validation, nearest neighbor/nearby day clusters, manual ordering, rain,
meal windows, exact event dates/hours, event collisions/unknown time, capacity,
duplicates, impossible durations, no new places, metadata edits, deep clone,
delete, storage reload and retained itinerary snapshots after unsaving.

UI tests exercise province → places → save → Saved → multi-select → suggest →
edit time/note → change day → unsave → remount/reload. They also test date and
province validation, confirmation/cancel of deletion, editing status, duplicate
trips, overlap rejection and manually assigning capacity leftovers to a new day.
Existing B2B and production Semantic Search tests remain in the full suite.

Open `http://localhost:5173/trips`. Storage is specific to this browser origin
and the selected data mode.
Chrome headless screenshots covered trip detail at 1440×960 and both the list
and detail at 390×844 in fixed-width frames. Interaction coverage comes from
component tests. The subsequent Da Nang and An Giang province cover SVGs
were checked for XML validity and HTTP 200 on the preview server.

Verification from `frontend` on 2026-12-14:

- `npm.cmd run build` passed with the Vite chunk size advisory.
- `npm.cmd run lint` passed.
- `npm.cmd test -- --maxWorkers=1` passed all 116 tests in 27 files.
