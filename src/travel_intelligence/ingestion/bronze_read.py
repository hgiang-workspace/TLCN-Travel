"""Hash-pinned, read-only access to immutable Bronze v2 Parquet objects."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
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
    parquet_keys: list[str] = field(default_factory=list)
    parquet_sha256s: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        object.__setattr__(self, "parquet_keys", list(self.parquet_keys))
        object.__setattr__(self, "parquet_sha256s", list(self.parquet_sha256s))


@dataclass(frozen=True)
class BronzeVerification:
    reference: str
    sha256: str
    queryable: bool


def _sha256(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _pin_shards(pin: BronzeObjectPin) -> tuple[tuple[str, str], ...]:
    """Return (key, sha256) for every shard; legacy pins have a single shard."""
    if not pin.parquet_keys:
        return ((pin.parquet_key, pin.parquet_sha256),)
    if len(pin.parquet_keys) != len(pin.parquet_sha256s):
        raise BronzeConsistencyError("Bronze pin shard keys/hashes are mismatched")
    if any(not key for key in pin.parquet_keys):
        raise BronzeConsistencyError("Bronze pin shard key is invalid")
    if pin.parquet_keys[0] != pin.parquet_key:
        raise BronzeConsistencyError("Bronze pin primary shard key is inconsistent")
    if pin.parquet_sha256s[0] != pin.parquet_sha256:
        raise BronzeConsistencyError("Bronze pin primary shard hash is inconsistent")
    return tuple(zip(pin.parquet_keys, pin.parquet_sha256s, strict=True))


def pin_bronze_objects(
    store: ObjectStore, keys: list[str]
) -> tuple[BronzeObjectPin, ...]:
    """Resolve explicit manifest keys into content pins before validation."""
    output = []
    for key in sorted(keys):
        manifest_bytes = store.get(key)
        if manifest_bytes is None:
            raise BronzeConsistencyError(f"Bronze manifest is missing: {key}")
        try:
            manifest = json.loads(manifest_bytes)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise BronzeConsistencyError(
                f"Bronze manifest is not valid JSON: {key}"
            ) from exc
        if not isinstance(manifest, dict):
            raise BronzeConsistencyError(f"Bronze manifest is not an object: {key}")
        parquet_key = manifest.get("parquet_key")
        if not isinstance(parquet_key, str) or not parquet_key:
            raise BronzeConsistencyError(
                f"Bronze manifest parquet_key is invalid: {key}"
            )
        manifest_keys = manifest.get("parquet_keys")
        if manifest_keys is None:
            parquet_keys = [parquet_key]
        elif (
            not isinstance(manifest_keys, list)
            or not manifest_keys
            or any(not isinstance(item, str) or not item for item in manifest_keys)
        ):
            raise BronzeConsistencyError(
                f"Bronze manifest parquet_keys is invalid: {key}"
            )
        else:
            parquet_keys = manifest_keys
        if parquet_keys[0] != parquet_key:
            raise BronzeConsistencyError(
                f"Bronze manifest parquet_keys does not start with parquet_key: {key}"
            )
        parquet_sha256s = []
        for shard_key in parquet_keys:
            parquet_bytes = store.get(shard_key)
            if parquet_bytes is None:
                raise BronzeConsistencyError(
                    f"Bronze Parquet is missing: {shard_key}"
                )
            parquet_sha256s.append(_sha256(parquet_bytes))
        output.append(
            BronzeObjectPin(
                key,
                _sha256(manifest_bytes),
                parquet_key,
                parquet_sha256s[0],
                tuple(parquet_keys),
                tuple(parquet_sha256s),
            )
        )
    return tuple(output)


def _read_parquet(parquet_bytes: bytes) -> pq.ParquetFile:
    """Open and touch the footer so corrupt bytes fail as a contract error."""
    try:
        parquet = pq.ParquetFile(BytesIO(parquet_bytes))
        parquet.metadata
        return parquet
    except Exception as exc:
        raise BronzeConsistencyError("Bronze Parquet is unreadable") from exc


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

    def _load(
        self, pin: BronzeObjectPin
    ) -> tuple[dict[str, Any], list[tuple[str, str, bytes]]]:
        manifest_bytes = self.store.get(pin.manifest_key)
        if manifest_bytes is None:
            raise BronzeConsistencyError(
                f"pinned Bronze object is unavailable: {pin.manifest_key}"
            )
        if _sha256(manifest_bytes) != pin.manifest_sha256:
            raise BronzeConsistencyError("Bronze manifest hash mismatch")
        shards: list[tuple[str, str, bytes]] = []
        for shard_key, shard_sha256 in _pin_shards(pin):
            parquet_bytes = self.store.get(shard_key)
            if parquet_bytes is None:
                raise BronzeConsistencyError(
                    f"pinned Bronze object is unavailable: {shard_key}"
                )
            if _sha256(parquet_bytes) != shard_sha256:
                raise BronzeConsistencyError("Bronze Parquet hash mismatch")
            shards.append((shard_key, shard_sha256, parquet_bytes))
        try:
            manifest = json.loads(manifest_bytes)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise BronzeConsistencyError("Bronze manifest is not valid JSON") from exc
        self._validate_manifest(manifest, pin)
        return manifest, shards

    def _validate_manifest(self, manifest: Any, pin: BronzeObjectPin) -> None:
        if not isinstance(manifest, dict):
            raise BronzeConsistencyError("Bronze manifest is not an object")
        source_id = manifest.get("source_id")
        if (
            manifest.get("status") != "success"
            or manifest.get("contract_version") != "bronze-contract-v2"
            or manifest.get("schema_version") != "bronze-v2"
            or not isinstance(source_id, str)
            or source_id not in self.allowed_sources
            or manifest.get("parquet_key") != pin.parquet_key
        ):
            raise BronzeConsistencyError("Bronze manifest is ineligible")
        batch_id = manifest.get("batch_id")
        if not isinstance(batch_id, str) or not batch_id:
            raise BronzeConsistencyError("Bronze manifest batch_id is invalid")
        manifest_keys = manifest.get("parquet_keys")
        if manifest_keys is not None:
            if (
                not isinstance(manifest_keys, list)
                or not manifest_keys
                or any(
                    not isinstance(item, str) or not item for item in manifest_keys
                )
                or tuple(manifest_keys)
                != tuple(key for key, _ in _pin_shards(pin))
            ):
                raise BronzeConsistencyError("Bronze manifest is ineligible")
        row_count = manifest.get("row_count")
        if isinstance(row_count, bool) or not isinstance(row_count, int):
            raise BronzeConsistencyError("Bronze manifest row_count is invalid")
        if row_count < 0:
            raise BronzeConsistencyError("Bronze manifest row_count is invalid")
        payload_hashes = manifest.get("payload_hashes")
        if not isinstance(payload_hashes, list) or any(
            not isinstance(item, str) for item in payload_hashes
        ):
            raise BronzeConsistencyError(
                "Bronze manifest payload_hashes is invalid"
            )

    def verify(self, pins: Iterable[BronzeObjectPin]) -> tuple[BronzeVerification, ...]:
        results: list[BronzeVerification] = []
        for pin in sorted(pins, key=lambda item: item.manifest_key):
            _, shards = self._load(pin)
            results.append(
                BronzeVerification(pin.manifest_key, pin.manifest_sha256, True)
            )
            for shard_key, shard_sha256, parquet_bytes in shards:
                _read_parquet(parquet_bytes)
                results.append(
                    BronzeVerification(shard_key, shard_sha256, True)
                )
        if not results:
            raise BronzeConsistencyError("at least one Bronze object pin is required")
        return tuple(results)

    def records(self, pins: Iterable[BronzeObjectPin]) -> Iterator[dict[str, Any]]:
        for pin in sorted(pins, key=lambda item: item.manifest_key):
            manifest, shards = self._load(pin)
            observed_indices: set[int] = set()
            observed_hashes: list[str] = []
            rows_with_origin: list[tuple[dict[str, Any], str, str]] = []
            for shard_key, shard_sha256, parquet_bytes in shards:
                parquet = _read_parquet(parquet_bytes)
                try:
                    rows = [
                        row
                        for batch in parquet.iter_batches(batch_size=512)
                        for row in batch.to_pylist()
                    ]
                except Exception as exc:
                    raise BronzeConsistencyError(
                        "Bronze Parquet rows are unreadable"
                    ) from exc
                for row in rows:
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
                    rows_with_origin.append((row, shard_key, shard_sha256))
            if len(rows_with_origin) != manifest["row_count"]:
                raise BronzeConsistencyError("Bronze row count mismatch")
            if observed_hashes != manifest["payload_hashes"]:
                raise BronzeConsistencyError("Bronze payload hash list mismatch")
            for row, shard_key, shard_sha256 in rows_with_origin:
                yield {
                    **row,
                    "bronze_object_uri": f"s3://{shard_key}",
                    "bronze_object_sha256": shard_sha256,
                    "manifest_key": pin.manifest_key,
                }


__all__ = [
    "BronzeConsistencyError",
    "BronzeObjectPin",
    "BronzeSnapshotReader",
    "BronzeVerification",
]
