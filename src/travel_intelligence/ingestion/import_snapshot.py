"""Shared validated local-snapshot import; collection/crawling is a separate step."""

import json
from dataclasses import replace
from pathlib import Path

from .adapters import (
    BronzeAdapterResult,
    ValidationIssue,
    adapt_foody,
    adapt_tiktok,
    adapt_tourism_events,
    adapt_tripadvisor,
    adapt_vexere,
    adapt_vexere_route,
)
from .blog import adapt_blog
from .mia import adapt_mia
from .booking import adapt_booking, load_booking_geography
from .google_trends import prepare_combined_csv, prepare_snapshot
from .tiktok_reviewed import (
    ReviewedTikTokBatch,
    adapt_reviewed_tiktok,
    adapt_reviewed_tiktok_snapshot,
)
from .vexere_geography import adapt_vexere_geography

ADAPTERS = {
    "blog": adapt_blog,
    "mia": adapt_mia,
    "tripadvisor": adapt_tripadvisor,
    "foody": adapt_foody,
    "tiktok": adapt_tiktok,
    "vexere": adapt_vexere,
    "vexere_geography": adapt_vexere_geography,
    "vexere_route": adapt_vexere_route,
    "google_trends": prepare_snapshot,
    "tourism_events": adapt_tourism_events,
    "booking": adapt_booking,
}
IMPORT_SOURCES = (*ADAPTERS, "tiktok_reviewed")


def prepare_import(source: str, path: Path):
    if source not in ADAPTERS:
        raise ValueError("Unsupported ingestion source")
    result = ADAPTERS[source](path)
    if result.rejected_records or not result.accepted_records:
        message = (
            f"Snapshot rejected: accepted={result.accepted_records}, "
            f"rejected={result.rejected_records}"
        )
        if source in {"tourism_events", "vexere_route", "booking"} and result.errors:
            first = result.errors[0]
            message += f"; record {first.record_position + 1}: {first.code}"
        raise ValueError(message)
    return result


def prepare_import_batches(
    source: str,
    path: Path,
    *,
    raw_path: Path | None = None,
    cleaned_path: Path | None = None,
) -> tuple[BronzeAdapterResult | ReviewedTikTokBatch, ...]:
    if source == "tiktok_reviewed":
        if raw_path is not None and cleaned_path is None:
            return (adapt_reviewed_tiktok(path, raw_path),)
        if cleaned_path is not None and raw_path is None:
            return (adapt_reviewed_tiktok_snapshot(path, cleaned_path),)
        raise ValueError(
            "tiktok_reviewed requires exactly one of raw_snapshot or cleaned_snapshot"
        )
    if raw_path is not None or cleaned_path is not None:
        raise ValueError(
            "raw_snapshot and cleaned_snapshot are only supported for tiktok_reviewed"
        )
    if source == "booking" and path.is_dir():
        return prepare_booking_directory(path)
    if source == "google_trends" and path.suffix.lower() == ".csv":
        return prepare_combined_csv(path)
    return (prepare_import(source, path),)


def prepare_booking_directory(path):
    root = Path(path).resolve()
    files = sorted(root.glob("*/booking_comments.json"))
    if not files:
        raise ValueError("Booking directory requires */booking_comments.json files")
    if any(not p.is_file() or not p.resolve().is_relative_to(root) for p in files):
        raise ValueError("Booking file must remain inside the selected directory")
    geography = load_booking_geography()
    batches, identities, scopes = [], set(), {}
    for file in files:
        batch = adapt_booking(file, geography=geography)
        if batch.rejected_records or not batch.accepted_records:
            detail = batch.errors[0] if batch.errors else None
            raise ValueError(
                f"Booking file {file.parent.name}/{file.name} rejected: "
                f"accepted={batch.accepted_records}, "
                f"rejected={batch.rejected_records}; {detail}"
            )
        warnings = list(batch.warnings)
        for row in batch.rows:
            if row.source_record_id in identities:
                raise ValueError("Duplicate Booking record_id across input files")
            identities.add(row.source_record_id)
            scope = json.loads(row.payload_json)["province_id_raw"]
            if row.source_uri in scopes and scopes[row.source_uri] != scope:
                warnings.append(
                    ValidationIssue(
                        "cross_target_property", row.source_uri, row.source_row_index
                    )
                )
            scopes.setdefault(row.source_uri, scope)
        batches.append(replace(batch, warnings=tuple(warnings)))
    return tuple(batches)
