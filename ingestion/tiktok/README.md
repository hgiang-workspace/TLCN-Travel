# TikTok collection for B2B

Local adaptation of the owner-supplied Downloads crawler and keyword CSV.
Original files are unchanged. No live collection or new dependency installation
was performed while preparing these files.

## Keyword mapping

`key_word.csv` contains 293 stable keyword IDs (the original STT), unchanged
keyword text, and explicit Vietnamese province labels. Province labels translate
the source keyword's trailing target label, e.g. Da Nang -> Đà Nẵng. They are
**search targets**, not verified video locations or verified administrative
boundaries. Potentially irrelevant/mislabeled source keywords are retained for
review instead of silently reassigned. Every association starts `unreviewed`.
This file does not claim canonical `geo_id`/`geography_sk` mappings.

## Offline plan

From the repository root:

```powershell
python ingestion/tiktok/crawler.py --keyword-id 1
```

Defaults: one keyword, up to ten videos, up to ten comments/video, five-second
delays. PLAN creates no files, browser or network requests; it does not need
Selenium. `--keyword-id` can be repeated. `--limit-keywords N` bounds the number
of selected CSV rows (in CSV order); it defaults to one even with multiple IDs.

## Live sample (not yet verified)

Requires an existing approved Selenium + compatible Chrome/driver environment.
Selenium is not currently part of the project's pinned dependencies. Do not add
undetected_chromedriver or automation-concealment settings. Only collect where
permitted by source policies. A challenge/login prompt pauses for manual action
in the visible Chrome window for up to 300 seconds. The crawler does not solve,
click or drag the challenge. Once cleared, the same session continues. Timeout
or Ctrl+C retains the checkpoint and stops. Hard access-denied/rate-limit messages
stop immediately. Override with `--manual-verification-timeout 0..900` (0 stops
immediately); this runtime setting does not change resume configuration matching.

```powershell
python ingestion/tiktok/crawler.py --keyword-id 1 --max-videos 3 --max-comments 3 --execute-crawl
```

This opens standard Chrome and writes a uniquely named
`ingestion/tiktok/data/raw/tiktok_<UTC-time>_<run-id>.json`.
The script prints the exact path. Do not assume browser selectors still work
until the small live sample is inspected. Empty results are not marked complete;
missing counters remain null and include raw text and quality flags.

## Continue or remeasure

Continue the **same run**, using its output path and the same video/comment/delay
limits. Successfully saved associations and completed keywords are skipped.
Resume can append keyword IDs while retaining all previous scope and data.
Existing IDs must keep their keyword text and target province. Extensions record
added IDs and the CSV hash under `run.keyword_extensions`.

```powershell
python ingestion/tiktok/crawler.py --keyword-id 1 --max-videos 3 --max-comments 3 --resume "ingestion/tiktok/data/raw/tiktok_<existing-batch>.json" --execute-crawl
```

To extend the first ten Đà Nẵng keywords to twenty keywords including TP.HCM
inside the same file (for a batch with 10-video/10-comment limits):

```powershell
python ingestion/tiktok/crawler.py --limit-keywords 20 --max-videos 10 --max-comments 10 --resume "ingestion/tiktok/data/raw/tiktok_20261118T104826Z_1207e968.json" --execute-crawl
```

Omit --execute-crawl to preview without saving. After interruption repeat the
same command. This extends a collection batch rather than refreshing old counters.

Measure the **same video IDs in a new run** with fresh counters/timestamps:

```powershell
python ingestion/tiktok/crawler.py --keyword-id 1 --max-videos 3 --max-comments 3 --refresh-from "ingestion/tiktok/data/raw/tiktok_<existing-batch>.json" --execute-crawl
```

`--refresh-from` accepts this new batch format only, not the legacy 185-video
list. The refresh input's hash is recorded. Each new run creates a new file.
To resume a refresh, pass both the same `--refresh-from` and `--resume` arguments.
Never run two processes against the same resume file.

## Output contract

One checkpoint JSON per batch, with:

- `run`: batch ID, UTC-aware timestamps, effective configuration, keyword file
  SHA256, `raw_format_version=tiktok-observations-v1`, status.
- `observations`: one observed video per run, raw URL/description/counter text,
  parsed counters (null if absent/ambiguous), original publication-date text,
  UTC observation time and collected comment sample.
- `associations`: one video/keyword pair with keyword ID/text, target province,
  observation ID and unreviewed relevance status.
- `completed_keyword_ids` and `errors`: checkpoint progress and failure evidence.

Cross-keyword videos reuse the same observation without losing keyword mappings.
Comment keys are local author/text hashes **within a video**, not source comment
IDs. Comment text retains digits, negation and dates; no numeric-tail stripping.
Comments are read from scoped data-e2e/class containers, allowing delayed panel
rendering and several no-progress rounds. Each observation adds
`comment_collection_status` (`disabled`, `not_collected`, `partial_sample`, or
`sample_limit_reached`) and `comment_matched_selector`. An empty result is not
proof that a video has no source comments; it carries `COMMENTS_NOT_COLLECTED`.
Batch `complete` still describes completed processing, not complete field coverage.
For already completed batches, use `--refresh-from` to try improved selectors;
`--resume` intentionally skips previously saved measurements.
K/M/B counts are source-rounded observations, not exact reconstructed counts.
No missing values are replaced with zero; no dates, engagement or relevance are
fabricated. This is a bounded convenience sample, not population coverage.

The reviewed snapshot is wired into `import_bronze` and the existing TikTok
Silver/Gold assets. The original raw observation envelope is cleaned and screened
before importing; `import_bronze` does not run cleaning or description screening.
The legacy `source=tiktok` adapter remains separate from `source=tiktok_reviewed`.

## Province and destination IDs

The crawler now resolves each keyword's province through
`configs/geography/province.csv` and `province_aliases.yaml`. It selects the
destination in `destination.csv` whose name matches that province's canonical
name and whose province_id agrees. `Huế` resolves to `thua-thien-hue` / 57;
`Lâm Đồng` resolves to `lam-dong` / 37, without inferring Đà Lạt from a keyword.
Unknown labels retain NULL IDs and produce a warning. Existing conflicting IDs
are rejected rather than overwritten.

`province_id` (string) and `destination_id` (integer) are saved in raw
`associations`, retained by `clean_tiktok.py`, and included in each Bronze
payload's associations. The payload also has the two fields at its root when
all associations share a single pair. Different pairs produce NULL root IDs;
individual associations remain intact. These are search-target IDs, retaining
`province_role=search_target_not_verified_video_location`, not verified video
locations. Video observations and comments are unchanged.

Catalog fingerprints and the mapping policy are recorded in
`run.geography_mapping` (raw) and `metadata.geography_mapping` (cleaned/reviewed),
then retained in Bronze `source_metadata`. Resume fills missing IDs in older
checkpoints while retaining observations, errors and completed keywords. The
checkpoint is saved only in CRAWL mode; PLAN remains read-only. A changed catalog
fingerprint or conflicting saved IDs requires the original catalogs to resume.

Use the project environment so the shared mapping module is available. Provide
the keyword CSV explicitly if `ingestion/tiktok/key_word.csv` is absent:

```bash
uv sync --dev
.venv/bin/python ingestion/tiktok/crawler.py \
  --keywords /path/to/key_word.csv --keyword-id 1

# Add --execute-crawl to collect; --resume keeps existing progress.
.venv/bin/python ingestion/tiktok/crawler.py \
  --keywords /path/to/key_word.csv --keyword-id 1 \
  --resume /path/to/existing-batch.json --execute-crawl
```

Keep the original limits when resuming. The crawler accepts `--provinces`,
`--destinations` and `--province-aliases` overrides. Use the same catalog contents
in the downstream project runtime; the default catalogs are used to validate
cleaning and Bronze imports.

### Add IDs to existing cleaned/reviewed files

```bash
.venv/bin/python scripts/ingestion/enrich_tiktok_geography.py \
  --cleaned data/raw/tiktok/tiktok_cleaned.json \
  --reviewed data/raw/tiktok/tiktok_reviewed_v2.json \
  --output-dir data/dagster-observation-inputs/tiktok
```

This writes `tiktok_cleaned_with_geography.json` and
`tiktok_reviewed_v2_with_geography.json`, leaving both originals unchanged.
Files are published atomically with mode 0644 so Dagster can read them. Repeating
the command returns `already_present` for identical outputs; different existing
outputs cause an error. If interrupted after the first output, repeating the
same command completes the pair. The script validates the original pair before
writing and verifies the enriched pair through the Bronze adapter afterwards.

Run job **import_bronze**, or Materialize **bronze_ingestion**, with:

```yaml
ops:
  bronze_importing:
    config:
      source: tiktok_reviewed
      snapshot: tiktok/tiktok_reviewed_v2_with_geography.json
      cleaned_snapshot: tiktok/tiktok_cleaned_with_geography.json
      ingest_date: '2026-12-15'
      execute_writes: true
```

The input directory must be mounted at `/opt/dagster/inputs`. Change ingest_date
to the intended run date. Existing Bronze envelopes, source_record_id values,
record_type `reviewed_video_snapshot`, asset keys and job names are retained.
The changed source files create a new content-derived batch. Old Bronze batches
are not edited or deleted. Reimporting the same pair verifies existing Parquet
and manifest and logs “Thành công, không có dữ liệu mới được cập nhật”.

No Iceberg schema changes are made. Existing TikTok Silver accepts the extra
payload fields but does not persist the new IDs in its current schema; Gold and
dashboards continue using their current releases until explicitly materialized.

The enriched input pair generated on 15/12/2026 contains 3,089 videos, 13,241
comments and 3,148 associations. All associations have both IDs; all videos have
one scope. All comments, video fields and original search labels are retained.

Actual Bronze publication run: `0e283cfd-6490-4dde-8b00-514677c4909d` — SUCCESS,
3,089 rows published. Re-executed with the same configuration using the UI's
**Re-execute all** button: `b47bdf61-ac9e-49e9-a7b3-fda429aefe73` — SUCCESS,
`already_published`, rows_updated = 0 and the expected no-new-data log.
Both runs use batch
`b_tiktok_57accdf551c3a21f94364622db64576faafc88db07c25a94c2f7d6995e040656`.

```text
s3://travel-lakehouse/bronze/tiktok/reviewed_video_snapshot/ingest_date=2026-12-15/batch_id=b_tiktok_57accdf551c3a21f94364622db64576faafc88db07c25a94c2f7d6995e040656/part-00000.parquet
s3://travel-lakehouse/bronze/_manifests/tiktok/b_tiktok_57accdf551c3a21f94364622db64576faafc88db07c25a94c2f7d6995e040656.json
```

Read-back verified the 11-column Bronze envelope, both root IDs for all 3,089
rows, 31 distinct province IDs, unchanged source video/comment content and the
unchanged previous Bronze manifest. Read-only conversion through the existing
Silver mapper produced 3,089 video and 13,241 comment rows. At that point only
Bronze had been updated. The simplified Silver tables below are a separate
materialization; the reviewed Silver tables and their Gold releases stay intact.

## Simplified Silver videos and comments

`travel.silver_v2.tiktok_videos` has exactly five business columns:
`video_id STRING NOT NULL`, `source_url STRING NOT NULL`, `description STRING`,
`province_id STRING`, `destination_id BIGINT`. Each row represents a source video;
video_id is TikTok's string ID. Missing descriptions remain NULL and do not remove
the video or its comments. Geographic IDs are search-target scopes from Bronze,
not verified video locations. Multiple scopes leave the two root IDs NULL.

`travel.silver_v2.tiktok_comments` has exactly three business columns:
`comment_id STRING NOT NULL`, `video_id STRING NOT NULL`, `content STRING NOT NULL`.
comment_id uses the existing stable ID function with video_id and comment_key;
it does not depend on batch or run time. Comments with identical text on different
videos remain separate. Source descriptions and comment content are retained
without rewriting. Duplicate identities, empty comments and broken relationships
fail validation before writing. Relevance labels do not filter this load.

The default input comes from the latest VERIFIED `tiktok_reviewed` materialization
of `bronze_ingestion` before the run cutoff. It must be one complete
`reviewed_video_snapshot`; legacy
`video` batches are rejected. DDL and the existing shared writer create only the
selected plural table if absent. This does not update `tiktok_video`,
`tiktok_comment`, `tiktok_video_reviewed`, `tiktok_comment_reviewed`, sentiment,
Gold or dashboards. No new dependency or service is needed.

Dagster job **load_tiktok_silver** selects:

```text
bronze_ingestion + iceberg/gold_v2/{province,destination}
    → iceberg/silver_v2/tiktok_videos
    → iceberg/silver_v2/tiktok_comments
```

Launch this job or Materialize both new assets with the default configuration;
no partition or config is required. Bronze is read from its materialized batch,
not imported again. Materializing comments alone requires the video table to
match the same incoming Bronze data; otherwise the asset reports the missing or
stale parent. Existing `load_places`, TripAdvisor/Foody jobs and dashboard jobs
keep their current selections.

The run-start cutoff is shared by both assets in Asia/Ho_Chi_Minh. Optional
`manifest_keys` and timezone-aware `as_of` values allow explicit backfills; use
the same overrides for both assets. Future-dated Bronze relative to the cutoff
is rejected. The loader pins province/destination snapshots, verifies geographic
IDs against them, and checks Bronze and logic hashes again before committing.

Business tables have no batch, version or collection-time columns. Input pins,
logic fingerprint, cutoff and output snapshot are recorded in Dagster metadata
and snapshot properties `silver.input-version`, `silver.input-pins`,
`silver.as-of`. Existing PostgreSQL advisory locks serialize TikTok writes from
UI and CLI. Content equality skips overwrite and snapshot creation, reporting
rows_updated = 0 and “Thành công, không có dữ liệu mới được cập nhật”. Previously
committed version/lineage is retained on a skip.

Iceberg commits the two tables separately. After interruption, rerun the job:
the already committed video table is compared and skipped, then comments can
finish. A source replacement is loaded as the selected complete snapshot; the
loader does not union overlapping historical snapshots.

```bash
docker exec travel-lakehouse-dagster-code-1 spark-submit --driver-memory 768m \
  /opt/dagster/app/scripts/silver/load_places.py --source tiktok --execute-writes

# Individual stages: videos first, then comments.
docker exec travel-lakehouse-dagster-code-1 spark-submit --driver-memory 768m \
  /opt/dagster/app/scripts/silver/load_places.py --source tiktok \
  --table tiktok_videos --execute-writes
```

Use `--table tiktok_comments` for the second stage. Use `--manifest-key <key>`
and `--as-of <ISO_TIMESTAMP_WITH_OFFSET>` to override the default source/cutoff.
Build/recreate dagster-code after source/config changes and reload its location.

Manual Trino checks:

```sql
DESCRIBE travel.silver_v2.tiktok_videos;
DESCRIBE travel.silver_v2.tiktok_comments;
SELECT count(*) FROM travel.silver_v2.tiktok_videos;
SELECT count(*) FROM travel.silver_v2.tiktok_comments;
SELECT count_if(description IS NULL), count_if(province_id IS NULL),
       count_if(destination_id IS NULL) FROM travel.silver_v2.tiktok_videos;

-- Each query below must return no rows.
SELECT video_id, count(*) FROM travel.silver_v2.tiktok_videos
GROUP BY video_id HAVING count(*) > 1;
SELECT comment_id, count(*) FROM travel.silver_v2.tiktok_comments
GROUP BY comment_id HAVING count(*) > 1;
SELECT c.comment_id FROM travel.silver_v2.tiktok_comments c
LEFT JOIN travel.silver_v2.tiktok_videos v ON c.video_id=v.video_id
WHERE v.video_id IS NULL;

SELECT v.province_id, count(*) AS comments
FROM travel.silver_v2.tiktok_comments c
JOIN travel.silver_v2.tiktok_videos v ON v.video_id=c.video_id
GROUP BY v.province_id ORDER BY comments DESC;
SELECT v.source_url, v.description, c.content
FROM travel.silver_v2.tiktok_comments c
JOIN travel.silver_v2.tiktok_videos v ON v.video_id=c.video_id
WHERE v.province_id='lam-dong' LIMIT 20;

SELECT snapshot_id, summary['silver.input-version'] AS input_version
FROM travel.silver_v2."tiktok_videos$snapshots";
SELECT snapshot_id, summary['silver.input-version'] AS input_version
FROM travel.silver_v2."tiktok_comments$snapshots";
```

### Simplified Silver verification on 15/12/2026

Source normalization on the real enriched input returned 3,089 videos and 13,241
comments. ID sets remain identical when input order is reversed; duplicate video
IDs are rejected. Ruff checks passed. No additional automated test suite was
introduced.

An injected interruption immediately after the actual video commit left snapshot
`1648074020361517084` intact, before any comment table commit. Launched
`load_tiktok_silver` from the UI with default config:
`f4d79de0-05ef-4f29-8d17-6d5391b603da` — SUCCESS. Videos were skipped, comments
were committed, and both assets used the same run-start cutoff.

| Table | Rows | Columns | Snapshot |
| --- | ---: | ---: | --- |
| travel.silver_v2.tiktok_videos | 3,089 | 5 | 1648074020361517084 |
| travel.silver_v2.tiktok_comments | 13,241 | 3 | 77928027378750112 |

Trino verified zero duplicate keys, orphan comments, empty comments and invalid
province/destination references. All videos have geographic IDs across 31 search
provinces; 641 descriptions remain NULL. SHOW CREATE TABLE confirmed locations
`s3://travel-lakehouse/warehouse/silver_v2/tiktok_videos` and
`s3://travel-lakehouse/warehouse/silver_v2/tiktok_comments`.

A CLI load overlapping the UI job completed exit code 0; both writes were skipped,
rows_updated = 0 and the same snapshots were retained. The injected-failure and
concurrent logs were captured at `/tmp/tiktok-silver-retry-check.log` and
`/tmp/tiktok-silver-concurrent.log` on the host.

Re-executed the complete job from the UI with its default configuration:
`0e8ca6aa-3b2b-4a66-8aaa-d7c5964ce10d` — SUCCESS. Both assets reported skipped,
rows_updated = 0, matching cutoff and input version. Each table still has exactly
one snapshot; the committed input version remains
`sha256:ece2f218e9ede7bc7b922e820a611aeced25c5834cbb75f3078fd6d12fee4586`.
The existing no-new-data log appeared on both asset steps.

The 13 protected snapshots of legacy/reviewed TikTok, TripAdvisor, Foody, OSM,
province/destination and existing TikTok Gold tables remained unchanged. Reloading
definitions after physical table creation confirmed one asset per new table and
the unchanged selection of the existing `load_places` job. Gold/dashboard output
was not rebuilt for these independent Silver tables. Sentiment is not included.
Read-only normalization through the shared loader also retained TripAdvisor's
4,000 places / 17,494 reviews and Foody's 2,855 places. No existing source tables
were rewritten for this check.

## Verification

```powershell
$env:UV_CACHE_DIR='.uv-cache'
uv run pytest tests/unit/test_tiktok_crawler.py -q -p no:cacheprovider
uv run ruff check ingestion/tiktok/crawler.py tests/unit/test_tiktok_crawler.py
```

Local tests cover unknown/abbreviated counters, stable keyword mapping, duplicate
IDs, cross-keyword deduplication and checkpoint reload, explicit refresh targets,
timezone-aware timestamps, URL host validation, offline plan and access stops.
Mapping tests additionally cover aliases, unknown provinces, conflicting IDs,
multiple scopes, legacy checkpoint enrichment, raw-to-clean-to-Bronze preservation
and repeat publication. Crawler tests use a small temporary keyword CSV rather
than depending on the operator's keyword file. No live crawl was run for this change.
