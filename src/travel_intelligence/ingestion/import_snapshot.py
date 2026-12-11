"""Shared validated local-snapshot import; collection/crawling is a separate step."""

from pathlib import Path

from .adapters import (
    BronzeAdapterResult,
    adapt_foody,
    adapt_tiktok,
    adapt_tourism_events,
    adapt_tripadvisor,
    adapt_vexere,
    adapt_vexere_route,
)
from .google_trends import prepare_combined_csv, prepare_snapshot
from .tiktok_reviewed import (
    ReviewedTikTokBatch,
    adapt_reviewed_tiktok,
    adapt_reviewed_tiktok_snapshot,
)

ADAPTERS = {
    "tripadvisor": adapt_tripadvisor,
    "foody": adapt_foody,
    "tiktok": adapt_tiktok,
    "vexere": adapt_vexere,
    "vexere_route": adapt_vexere_route,
    "google_trends": prepare_snapshot,
    "tourism_events": adapt_tourism_events,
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
        if source in {"tourism_events", "vexere_route"} and result.errors:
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
        raise ValueError("tiktok_reviewed requires exactly one of raw_snapshot or cleaned_snapshot")
    if raw_path is not None or cleaned_path is not None:
        raise ValueError("raw_snapshot and cleaned_snapshot are only supported for tiktok_reviewed")
    if source == "google_trends" and path.suffix.lower() == ".csv":
        return prepare_combined_csv(path)
    return (prepare_import(source, path),)
