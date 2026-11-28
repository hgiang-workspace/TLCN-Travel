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

This source raw envelope is NEW and is not yet wired into Bronze/Silver. Adapt
the ingestion mapping with keyword IDs, province roles, batch lineage and
observation/association separation before any downstream load. Existing Silver,
Gold, API pins, Vexere files and the old 185-video dataset are unchanged.

## Verification

```powershell
$env:UV_CACHE_DIR='.uv-cache'
uv run pytest tests/unit/test_tiktok_crawler.py -q -p no:cacheprovider
uv run ruff check ingestion/tiktok/crawler.py tests/unit/test_tiktok_crawler.py
```

Local tests cover unknown/abbreviated counters, stable keyword mapping, duplicate
IDs, cross-keyword deduplication and checkpoint reload, explicit refresh targets,
timezone-aware timestamps, URL host validation, offline plan and access stops.
Live browser behavior, source permission and end-to-end ingestion are NOT VERIFIED.
