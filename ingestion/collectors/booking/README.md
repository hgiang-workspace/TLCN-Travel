# Booking raw → Bronze v2 → Silver → place

Each Bronze row is one property observation under a search scope and stay context.
Use `source=booking`, `record_type=property_observation`. `source_record_id` retains
the raw record_id; `source_uri` is canonical_url. This record ID is not a Booking
hotel ID. Different search scopes or stays remain separate observations.

## Payload

The 11-column Bronze envelope is unchanged. `payload_json` retains all raw fields:
record_id, source, province, stay, entity_name, source_url, canonical_url, price_raw,
price_vnd, rating, address, images, reviews, status, missing_fields, error,
crawler_version, scraped_at, images_downloaded and review_count.

The original `province_id` (`vn-travel-geo:*`) is preserved as `province_id_raw`.
`province_id` now contains the province catalog ID and `destination_id` the matched
search destination ID, or NULL when unresolved. Examples: Phú Quốc maps to
`kien-giang` / 43, Vũng Tàu to `ba-ria-vung-tau` / 63. IDs are resolved using the
existing product geography taxonomy and province/destination CSV catalogs. A
known scope ID with a contradictory label is rejected; unknown scopes are retained
with NULL IDs and a warning.

`province_role=search_target_not_verified_property_location` explicitly describes
the IDs. Hotels returned for another province are not assigned a verified location
from that search target. `geography_mapping` records the mapping policy and
fingerprint. The batch identity incorporates raw bytes, Bronze contract version,
adapter/schema code and mapping catalog/logic fingerprints.

The raw `stay` object keeps checkin, checkout, group_adults, no_rooms,
group_children and children_ages. price_raw/price_vnd remain tied to that context;
no per-night price, tax or unavailable price is inferred. rating is the property
score, not an individual review score. review_count is the collected sample size,
not the property's total number of reviews.

Images remain metadata (`index`, `original_url`, `local_path`); binaries are not
embedded or uploaded. Reviews retain `index`, `key_review`, `detail_review` without
rewriting text. Raw files and local image files are unchanged. Missing raw values,
including empty strings, remain unchanged rather than being cleaned at Bronze.

## Input selection and validation

The default operational input is the directory containing province folders:
`data/raw/booking/by_province`. Only `*/booking_comments.json` is selected, in
sorted order. Each file creates one batch. The old root `booking_comments.json`
and images are excluded from this directory selection. An explicit single JSON
file is also supported.

The existing Booking Pydantic schema validates each raw record. Invalid source,
URL, stay ordering, timezone, array indices, inconsistent collected counts or
duplicate record IDs cause validation failure before publication. All selected
files are checked before the import begins writing. Symlinks escaping the selected
directory are rejected. Source `partial` and `error` statuses with valid core data
are retained with warnings. Cross-target canonical URLs generate warnings and
remain separate records; no Entity Resolution or hotel merging is performed.

## Run with Dagster

The existing input mount is `/opt/dagster/inputs`, normally backed by
`data/dagster-observation-inputs`. Stage only the JSON files there, preserving their
province subfolders, and make them readable to the container (0644 files, readable
directories). For the initial import this directory is:

```text
data/dagster-observation-inputs/booking/by_province/<scope>/booking_comments.json
```

Build/recreate dagster-code using the project's existing Compose overlays and
reload location `tlcn_m1_observe`. The image copies `ingestion/schemas` so the
adapter uses the existing Booking schema. No new dependency or service is needed.

Use job **import_bronze** or Materialize **bronze_ingestion** with:

```yaml
ops:
  bronze_importing:
    config:
      source: booking
      snapshot: booking/by_province
      ingest_date: '2026-12-15'
      execute_writes: true
```

Change ingest_date for the intended import. This shared import requires source,
snapshot and ingest_date; no partition is required. Set execute_writes to false
for a read-only preflight. Do not supply raw_snapshot or cleaned_snapshot; those
options belong to TikTok. Existing sources still accept file inputs only.

Storage follows the unchanged shared writer:

```text
s3://travel-lakehouse/bronze/booking/property_observation/ingest_date=<date>/batch_id=<id>/part-00000.parquet
s3://travel-lakehouse/bronze/_manifests/booking/<batch_id>.json
```

Each successful manifest is published after its Parquet has been verified. Repeat
the same job config to resume after interruption or check idempotence. Committed
batches return already_published, zero rows_updated and retain their first Parquet,
manifest, ingest timestamp and source filename. A changed province file creates
only that file's new batch; unchanged files are skipped. If all batches already
exist, Dagster logs “Thành công, không có dữ liệu mới được cập nhật”. Existing
snapshots/batches are not removed.

This stage stops at Bronze. It does not create Booking Iceberg tables, change
Silver/Gold schemas, run NLP, merge places, download images or crawl Booking again.

## Manual inspection

From the repository root, using the project Python environment:

```bash
.venv/bin/python -m pytest -q tests/unit/test_booking_bronze.py
```

Inspect one local input and the proposed payload without writes:

```python
from pathlib import Path
import json
from travel_intelligence.ingestion.booking import adapt_booking

batch = adapt_booking(Path("data/raw/booking/by_province/phu-quoc/booking_comments.json"))
print(batch.accepted_records, batch.rejected_records, batch.nested_review_count)
print(json.loads(batch.rows[0].payload_json))
```

Use the existing Bronze reader for MinIO read-back inside dagster-code, replacing
the manifest key with one reported by the Dagster run:

```python
import json
from travel_intelligence.ingestion.bronze_read import BronzeSnapshotReader, pin_bronze_objects
from travel_intelligence.ingestion.osm import object_store

with object_store() as store:
    pins = pin_bronze_objects(store, ["bronze/_manifests/booking/<batch_id>.json"])
    reader = BronzeSnapshotReader(store, allowed_sources={"booking"})
    for row in reader.records(pins):
        payload = json.loads(row["payload_json"])
        print(row["source_record_id"], payload["entity_name"], payload["province_id"],
              payload["destination_id"], len(payload["reviews"]))
        break
```

## Initial dataset survey

The surveyed province directory contains 60 JSON files, 682 observations, 665
distinct canonical property URLs, 5,835 reviews and 2,038 image references.
There are 581 partial records and 101 ok records; 544 observations have no
price_vnd, 36 have no rating and two have no address. All 60 search scopes can be
mapped to the current catalog. Seventeen canonical URLs appear in different
search scopes; this does not establish their physical province.

All 399 record IDs from the old aggregate file also occur in the province files,
so that aggregate is not included in the operational directory import. Counts
are observations from these files, not nationwide property coverage. Publication
and repeat-run results are recorded below only after actual execution.

## Verified execution on 15/12/2026

The adapter and existing-source regression checks passed 57 tests. LocalObjectStore
tests covered interruption after staging and successful retry without changing the
committed Parquet/manifest. Directory tests covered exclusion of the aggregate
file, cross-target records, duplicate identities and escaping symlinks. Ruff checks
passed; no dependency was added.

The deployed Dagster runtime includes the raw schema and accepts the Booking
directory configuration. First run `c7661818-4695-414f-9dba-fdc3ae5aaeaa`:
SUCCESS, state VERIFIED, 60 published batches, 682 rows_updated and 5,835 nested
reviews. All 682 observations were accepted. The 598 warnings comprise 581
crawler-status warnings and 17 cross-target property warnings.

MinIO read-back confirmed all 60 manifests and their 60 final Parquet files,
the 11-column Bronze envelope, 682 distinct source record IDs, 665 canonical
property URLs, 5,835 reviews and 2,038 image references. Every payload was compared
against its input: all original fields were preserved, with the original province
ID recovered from province_id_raw. All mapped IDs matched the live Iceberg
province/destination catalog. No Booking Iceberg table was created during that
Bronze-only run. All 60
original JSON files remained byte-identical to their staged copies.

Re-executed from Dagster UI using **Re-execute all** with the same configuration:
`bfe4885a-78c0-47b3-aafe-66dccac2807b` — SUCCESS, 60 skipped batches,
zero rows_updated, and the expected no-new-data log. Hashes of all 120 final
Parquet/manifest objects remained unchanged; the manifest count remained 60.
No live concurrent first publication or process kill during the 60-batch MinIO
run was simulated; the shared writer was reused unchanged.

Actual data prefix:

```text
s3://travel-lakehouse/bronze/booking/property_observation/ingest_date=2026-12-15/
s3://travel-lakehouse/bronze/_manifests/booking/
```

One real manifest for the read-back example:
`bronze/_manifests/booking/b_booking_03e86870c6e38e9474ba316cecf1d1fb7d3a9a42407721beac92e7e06d9fb5e5.json`.

## Silver booking_place

`travel.silver_v2.booking_place` contains one row per canonical property URL.
DDL is in `infra/spark/sql/silver_places.sql`; normalization reuses the shared
Silver writer and PostgreSQL advisory lock. No dependency was added.

| Column | Type | Nullable |
| --- | --- | --- |
| place_id | STRING | No |
| source_url | STRING | No |
| name | STRING | Yes |
| province_id | STRING | Yes |
| destination_id | BIGINT | Yes |
| address | STRING | Yes |
| rating | DOUBLE | Yes |
| province_method | STRING | No |
| price_vnd | BIGINT | Yes |

The source place_id hashes `silver-place-v2`, `booking` and canonical_url, so it
does not change with search scope or batch. Multiple observations of the same URL
use the latest non-empty/non-null value of each attribute by timezone-aware
scraped_at, with record_id as a deterministic tie-breaker. Different URLs are
retained for the existing cross-source entity resolution, rather than merged by
name during loading.

price_vnd is the advertised source price for **2 adults, 1 room, no children,
check-in Saturday 2026-12-19, check-out Sunday 2026-12-20**. It can be a starting
price; it is not assumed to include taxes or represent a standardized nightly
rate. No value is inferred when missing. The exact stay_context is read from
the selected Bronze group, checked for every observation and stored
in Dagster materialization metadata and Iceberg snapshot input pins. A different
stay is rejected instead of being silently mixed into this single-price table.

Geography is derived conservatively from explicit locality segments in address,
using the existing province aliases and pinned province/destination catalog.
`province_method` is `address_matched`, `unresolved` or `conflict`. Unknown or
conflicting province evidence leaves both IDs NULL. A recognized province can
have NULL destination_id if more than one specific destination is mentioned.
Search-scope IDs remain available in Bronze and are not treated as physical
location evidence. No coordinates are invented.

The loader selects the latest complete VERIFIED Booking import from Dagster
metadata before the run cutoff (currently 60 manifests / 682 observations).
Partial groups and mixed stays are rejected. The loader
uses the Dagster run start in Asia/Ho_Chi_Minh as its cutoff, validates immutable
Bronze pins and geography snapshots again before commit, and records technical
input-version/input-pins/as-of snapshot properties. Those are not business columns.
Rerunning equal content reports zero rows updated and creates no new snapshot.

In Dagster, run **load_booking_places** with its default configuration or select
asset **iceberg / silver_v2 / booking_place** and click **Materialize**. No partition
or YAML is required. Optional manifest_keys/as_of overrides support a deliberate
backfill. Missing Bronze manifests or incompatible stay context fail explicitly.
Then run **place_resolution_pipeline** to update candidates, place and mapping
from all four materialized Silver sources. The matching pipeline does not load
Bronze automatically. Existing jobs for TripAdvisor/Foody/TikTok keep their scope.

Equivalent commands, including repeat runs:

```bash
docker exec travel-lakehouse-dagster-code-1 spark-submit --driver-memory 768m \
  /opt/dagster/app/scripts/silver/load_places.py --source booking --execute-writes
docker exec travel-lakehouse-dagster-code-1 spark-submit --driver-memory 1536m \
  /opt/dagster/app/scripts/silver/resolve_places.py --stage all --execute-writes
```

Manual checks in Trino:

```sql
DESCRIBE travel.silver_v2.booking_place;
SELECT count(*) AS properties, count(DISTINCT place_id) AS unique_ids,
       count(DISTINCT source_url) AS unique_urls, count(price_vnd) AS priced,
       min(price_vnd) AS min_vnd, max(price_vnd) AS max_vnd
FROM travel.silver_v2.booking_place;
SELECT province_method, count(*) FROM travel.silver_v2.booking_place GROUP BY 1;
SELECT b.name AS booking_name, b.price_vnd, b.rating, b.province_method,
       b.source_url, m.place_id AS canonical_place_id, p.name AS canonical_name
FROM travel.silver_v2.booking_place b
JOIN travel.silver_v2.place_source_mapping m
  ON m.source='booking' AND m.source_key=b.place_id
JOIN travel.silver_v2.place p ON p.place_id=m.place_id
ORDER BY b.name;
SELECT source, source_key, count(*) FROM travel.silver_v2.place_source_mapping
GROUP BY 1,2 HAVING count(*)>1;
SELECT snapshot_id, summary['silver.input-version'] AS input_version,
       summary['silver.as-of'] AS as_of, summary['silver.input-pins'] AS input_pins
FROM travel.silver_v2."booking_place$snapshots";
```

Booking ratings and prices remain in booking_place; the existing ten-column
canonical place schema is unchanged. Reviews/images remain nested in Bronze in
this phase; no Booking review/image Silver table or UI integration is added.

### Verified Silver load

Default **Launch Run** from Dagster UI:
`82ce259c-5ede-421e-b474-887db0673d8f` — SUCCESS. All 60 published manifests were
read without rerunning ingestion: 682 observations produced 665 properties,
collapsing 17 repeated canonical URLs. Trino confirmed nine columns, 665 distinct
place IDs and URLs, no missing names, two missing addresses, 34 missing ratings
and 136 non-NULL prices (529 missing).

Geography: 483 address_matched, 175 unresolved, seven conflict. All 483 known
province/destination pairs exist and agree in the live catalog. The snapshot is
`2540571102573733894`, at
`s3://travel-lakehouse/warehouse/silver_v2/booking_place`.
The committed input version is
`sha256:8d30ac266c95eb9d0ff253e4cb5d0f86fa17d5b50030c781242cffcb6f0ab136`.

Source prices range from 200,000 to 150,000,000 VND. The maximum belongs to
PKE-1 Homestay Hai Duong and is retained as received; it needs source review
before price comparison. The next highest recorded price is 9,690,000 VND.
No source price is silently clamped or removed.

Two concurrent CLI repeats completed with exit code 0, status skipped,
rows_updated=0 and the same snapshot/input-version. PostgreSQL activity showed
one waiting on an advisory lock while the other held it; no duplicate write
occurred. Logs inside dagster-code: `/tmp/booking-concurrent-0.log` and
`/tmp/booking-concurrent-1.log` (temporary, not persistent container artifacts).
This phase did not simulate process termination immediately after an Iceberg
commit; the unchanged shared writer is reused.

Dagster UI **Re-execute all**, default configuration:
`2283e236-4c43-4fc0-8e8f-04f4ee6ffac0` — SUCCESS, status skipped,
665 rows retained, zero rows_updated, identical snapshot and input-version.
The log reports “Thành công, không có dữ liệu mới được cập nhật”.

Direct asset-page **Materialize**, with default configuration and no partition:
`7563ea14-e680-4396-9854-7bb284b4de9d` — SUCCESS. The selection contained only
`iceberg/silver_v2/booking_place`; 665 rows retained, zero rows_updated, snapshot
unchanged. Trino also confirmed the Booking table still has a single snapshot.

The four-source matching job also completed successfully. Actual counts and
validation SQL are recorded in `docs/technical/place_resolution.md`.
