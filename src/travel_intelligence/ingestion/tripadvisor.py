"""Compatibility imports for ingestion jobs that used the former module."""

from .adapters import (
    BronzeAdapterResult,
    BronzeRow,
    adapt_tripadvisor,
    batch_id_for,
    canonical_json,
    payload_hash,
)

__all__ = [
    "BronzeAdapterResult",
    "BronzeRow",
    "adapt_tripadvisor",
    "batch_id_for",
    "canonical_json",
    "payload_hash",
]
