"""Shared validated local-snapshot import; collection/crawling is a separate step."""

from pathlib import Path

from .multisource import adapt_foody, adapt_tiktok, adapt_vexere
from .tripadvisor import adapt_tripadvisor

ADAPTERS = {
    "tripadvisor": adapt_tripadvisor,
    "foody": adapt_foody,
    "tiktok": adapt_tiktok,
    "vexere": adapt_vexere,
}


def prepare_import(source: str, path: Path):
    if source not in ADAPTERS:
        raise ValueError("Unsupported ingestion source")
    result = ADAPTERS[source](path)
    if result.rejected_records or not result.accepted_records:
        raise ValueError(
            f"Snapshot rejected: accepted={result.accepted_records}, "
            f"rejected={result.rejected_records}"
        )
    return result
