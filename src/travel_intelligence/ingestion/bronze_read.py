"""Hash-pinned, read-only access to immutable Bronze v2 Parquet objects."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from io import BytesIO
from typing import Any

import pyarrow.parquet as pq

from travel_intelligence.ingestion.bronze_writer import ObjectStore


class BronzeConsistencyError(RuntimeError):
    """Raised when an immutable Bronze input cannot be proven."""


@dataclass(frozen=True)
class BronzeObjectPin:
    manifest_key: str
    manifest_sha256: str
    parquet_key: str
    parquet_sha256: str


@dataclass(frozen=True)
class BronzeVerification:
    reference: str
    sha256: str
    queryable: bool


def _sha256(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def pin_bronze_objects(
    store: ObjectStore, keys: list[str]
) -> tuple[BronzeObjectPin, ...]:
    """Resolve explicit manifest keys into content pins before validation."""
    output = []
    for key in sorted(keys):
        manifest_bytes = store.get(key)
        if manifest_bytes is None:
            raise BronzeConsistencyError(f"Bronze manifest is missing: {key}")
        manifest = json.loads(manifest_bytes)
        parquet_key = str(manifest.get("parquet_key") or "")
        parquet_bytes = store.get(parquet_key)
        if parquet_bytes is None:
            raise BronzeConsistencyError(f"Bronze Parquet is missing: {parquet_key}")
        output.append(
            BronzeObjectPin(
                key, _sha256(manifest_bytes), parquet_key, _sha256(parquet_bytes)
            )
        )
    return tuple(output)


class BronzeSnapshotReader:
    """Stream only explicitly pinned Bronze v2 objects; never use latest state."""

    def __init__(
        self,
        store: ObjectStore,
        *,
        allowed_sources: Iterable[str] = ("tripadvisor",),
    ) -> None:
        self.store = store
        self.allowed_sources = frozenset(allowed_sources)
        if not self.allowed_sources:
            raise ValueError("at least one allowed Bronze source is required")

    def _load(self, pin: BronzeObjectPin) -> tuple[dict[str, Any], bytes]:
        manifest_bytes = self.store.get(pin.manifest_key)
        parquet_bytes = self.store.get(pin.parquet_key)
        if manifest_bytes is None or parquet_bytes is None:
            raise BronzeConsistencyError(
                f"pinned Bronze object is unavailable: {pin.manifest_key}"
            )
        if _sha256(manifest_bytes) != pin.manifest_sha256:
            raise BronzeConsistencyError("Bronze manifest hash mismatch")
        if _sha256(parquet_bytes) != pin.parquet_sha256:
            raise BronzeConsistencyError("Bronze Parquet hash mismatch")
        manifest = json.loads(manifest_bytes)
        if (
            manifest.get("status") != "success"
            or manifest.get("contract_version") != "bronze-contract-v2"
            or manifest.get("schema_version") != "bronze-v2"
            or manifest.get("source_id") not in self.allowed_sources
            or manifest.get("parquet_key") != pin.parquet_key
        ):
            raise BronzeConsistencyError("Bronze manifest is ineligible")
        return manifest, parquet_bytes

    def verify(self, pins: Iterable[BronzeObjectPin]) -> tuple[BronzeVerification, ...]:
        results: list[BronzeVerification] = []
        for pin in sorted(pins, key=lambda item: item.manifest_key):
            self._load(pin)
            results.extend(
                (
                    BronzeVerification(pin.manifest_key, pin.manifest_sha256, True),
                    BronzeVerification(pin.parquet_key, pin.parquet_sha256, True),
                )
            )
        if not results:
            raise BronzeConsistencyError("at least one Bronze object pin is required")
        return tuple(results)

    def records(self, pins: Iterable[BronzeObjectPin]) -> Iterator[dict[str, Any]]:
        for pin in sorted(pins, key=lambda item: item.manifest_key):
            manifest, parquet_bytes = self._load(pin)
            parquet = pq.ParquetFile(BytesIO(parquet_bytes))
            observed_rows = 0
            observed_indices: set[int] = set()
            observed_hashes: list[str] = []
            for batch in parquet.iter_batches(batch_size=512):
                for row in batch.to_pylist():
                    observed_rows += 1
                    if (
                        row.get("source_id") != manifest["source_id"]
                        or row.get("batch_id") != manifest["batch_id"]
                    ):
                        raise BronzeConsistencyError(
                            "Bronze row source/batch identity mismatch"
                        )
                    index = row.get("source_row_index")
                    if (
                        isinstance(index, bool)
                        or not isinstance(index, int)
                        or index < 0
                        or index in observed_indices
                    ):
                        raise BronzeConsistencyError(
                            "Bronze source_row_index is invalid or duplicated"
                        )
                    observed_indices.add(index)
                    observed_hashes.append(str(row.get("payload_hash") or ""))
                    yield {
                        **row,
                        "bronze_object_uri": f"s3://{pin.parquet_key}",
                        "bronze_object_sha256": pin.parquet_sha256,
                        "manifest_key": pin.manifest_key,
                    }
            if observed_rows != int(manifest["row_count"]):
                raise BronzeConsistencyError("Bronze row count mismatch")
            if observed_hashes != list(manifest.get("payload_hashes") or ()):
                raise BronzeConsistencyError("Bronze payload hash list mismatch")


__all__ = [
    "BronzeConsistencyError",
    "BronzeObjectPin",
    "BronzeSnapshotReader",
    "BronzeVerification",
]
