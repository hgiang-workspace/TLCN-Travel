"""Shared validated local-snapshot import; collection/crawling is a separate step."""

from pathlib import Path

from .adapters import (
    BronzeAdapterResult,
    adapt_foody,
    adapt_tiktok,
    adapt_tourism_events,
    adapt_tripadvisor,
    adapt_vexere,
)
from .google_trends import prepare_combined_csv, prepare_snapshot

ADAPTERS = {
    "tripadvisor": adapt_tripadvisor,
    "foody": adapt_foody,
    "tiktok": adapt_tiktok,
    "vexere": adapt_vexere,
    "google_trends": prepare_snapshot,
    "tourism_events": adapt_tourism_events,
}


def prepare_import(source: str, path: Path):
    if source not in ADAPTERS:
        raise ValueError("Unsupported ingestion source")
    result = ADAPTERS[source](path)
    if result.rejected_records or not result.accepted_records:
        message = (
            f"Snapshot rejected: accepted={result.accepted_records}, "
            f"rejected={result.rejected_records}"
        )
        if source == "tourism_events" and result.errors:
            first = result.errors[0]
            message += f"; record {first.record_position + 1}: {first.code}"
        raise ValueError(message)
    return result


def prepare_import_batches(source: str, path: Path) -> tuple[BronzeAdapterResult, ...]:
    if source == "google_trends" and path.suffix.lower() == ".csv":
        return prepare_combined_csv(path)
    return (prepare_import(source, path),)
