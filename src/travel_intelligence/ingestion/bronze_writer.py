"""Source-agnostic, staged Bronze Parquet publication."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from dataclasses import dataclass
from datetime import date, datetime, timezone
from io import BytesIO
from pathlib import Path
from typing import Protocol

import pyarrow as pa
import pyarrow.parquet as pq
import urllib3

from .adapters import BronzeRow

SHARD_ROW_LIMIT = 100_000
PARQUET_CONTENT_TYPE = "application/vnd.apache.parquet"
MANIFEST_CONTENT_TYPE = "application/json"
CONTRACT_VERSION = "bronze-contract-v2"
SCHEMA_VERSION = "bronze-v2"


class BronzeWriteError(ValueError):
    """Base exception for Bronze write operations."""


class BronzeIntegrityError(BronzeWriteError):
    """Raised when written data fails verification."""


class BronzeSecurityError(BronzeWriteError):
    """Raised when an identifier or object key violates sandbox constraints."""


BRONZE_SCHEMA = pa.schema(
    [
        ("source_id", pa.string()),
        ("record_type", pa.string()),
        ("source_record_id", pa.string()),
        ("source_uri", pa.string()),
        ("batch_id", pa.string()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
        ("source_collected_at_raw", pa.string()),
        ("source_file", pa.string()),
        ("payload_hash", pa.string()),
        ("payload_json", pa.string()),
        ("source_row_index", pa.int64()),
    ]
)


class ObjectStore(Protocol):
    def get(self, key: str) -> bytes | None: ...

    def put(self, key: str, data: bytes, content_type: str) -> None: ...


@dataclass(frozen=True)
class PublicationResult:
    batch_id: str
    status: str
    parquet_key: str
    manifest_key: str
    row_count: int
    nested_review_count: int
    payload_hashes: tuple[str, ...]
    parquet_keys: tuple[str, ...] = ()


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _validate_identifier(value: str, name: str) -> None:
    """Validate source_id, record_type: lowercase alphanumeric + underscore."""
    if not isinstance(value, str) or re.fullmatch(r"[a-z][a-z0-9_]*", value) is None:
        raise BronzeSecurityError(
            f"{name} must match ^[a-z][a-z0-9_]*$, got: {value!r}"
        )


def _validate_bucket_prefix(value: str) -> None:
    """Validate bucket_prefix: alphanumeric + / _ -."""
    if (
        not isinstance(value, str)
        or re.fullmatch(r"[a-zA-Z][a-zA-Z0-9/_-]*", value) is None
    ):
        raise BronzeSecurityError(
            f"bucket_prefix must match ^[a-zA-Z][a-zA-Z0-9/_-]*$, got: {value!r}"
        )


def _validate_batch_id(value: str) -> None:
    """Keep batch ids safe to interpolate into object keys."""
    if (
        not isinstance(value, str)
        or re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}", value) is None
    ):
        raise BronzeSecurityError(
            f"batch_id must match ^[a-zA-Z0-9][a-zA-Z0-9_-]{{0,127}}$, got: {value!r}"
        )


def _rows_table(rows: tuple[BronzeRow, ...]) -> pa.Table:
    values = {field.name: [] for field in BRONZE_SCHEMA}
    for row in rows:
        values["source_id"].append(row.source_id)
        values["record_type"].append(row.record_type)
        values["source_record_id"].append(row.source_record_id)
        values["source_uri"].append(row.source_uri)
        values["batch_id"].append(row.batch_id)
        values["ingested_at"].append(
            datetime.fromisoformat(row.ingested_at.replace("Z", "+00:00"))
        )
        values["source_collected_at_raw"].append(row.source_collected_at_raw)
        values["source_file"].append(row.source_file)
        values["payload_hash"].append(row.payload_hash)
        values["payload_json"].append(row.payload_json)
        values["source_row_index"].append(row.source_row_index)
    return pa.Table.from_pydict(values, schema=BRONZE_SCHEMA)


def _parquet_bytes(rows: tuple[BronzeRow, ...]) -> bytes:
    output = BytesIO()
    pq.write_table(_rows_table(rows), output, compression="zstd")
    return output.getvalue()


def _shard_rows(
    rows: tuple[BronzeRow, ...], shard_size: int
) -> list[tuple[BronzeRow, ...]]:
    if not rows:
        return [()]
    return [
        rows[index : index + shard_size]
        for index in range(0, len(rows), shard_size)
    ]


def _verify_parquet(
    data: bytes, rows: tuple[BronzeRow, ...], nested_field: str | None
) -> tuple[int, int]:
    try:
        table = pq.read_table(BytesIO(data))
    except Exception as exc:
        raise BronzeIntegrityError(f"Bronze Parquet is unreadable: {exc}") from exc
    if table.schema != BRONZE_SCHEMA:
        raise BronzeIntegrityError("Bronze Parquet schema mismatch")
    actual = table.to_pylist()
    expected = _rows_table(rows).to_pylist()
    if len(actual) != len(expected):
        raise BronzeIntegrityError("Bronze Parquet row count mismatch")
    # A resumed process may have a new clock/path. Preserve the first stored
    # ingestion timestamp/source filename while verifying every identity/payload
    # field against the freshly validated, identical raw input.
    ignored = {"ingested_at", "source_file"}
    if rows and rows[0].source_id == "google_trends":
        # Trends batch identity excludes the collection clock.
        ignored.add("source_collected_at_raw")
    for stored, wanted in zip(actual, expected, strict=True):
        if any(
            stored[name] != wanted[name]
            for name in table.column_names
            if name not in ignored
        ):
            raise BronzeIntegrityError(
                "Parquet source identity/payload reconciliation failed"
            )
        timestamp = stored["ingested_at"]
        if not isinstance(timestamp, datetime) or timestamp.utcoffset() is None:
            raise BronzeIntegrityError(
                "Bronze ingestion timestamp is missing or invalid"
            )
        if not isinstance(stored["source_file"], str) or not stored["source_file"]:
            raise BronzeIntegrityError("Bronze source file provenance is missing")
    indices = [row["source_row_index"] for row in actual]
    if any(index is None or index < 0 for index in indices) or len(set(indices)) != len(
        indices
    ):
        raise BronzeIntegrityError("source_row_index must be unique and non-negative")
    nested_count = 0
    if nested_field:
        for row in actual:
            try:
                nested_count += len(json.loads(row["payload_json"])[nested_field])
            except (json.JSONDecodeError, KeyError, TypeError) as exc:
                raise BronzeIntegrityError(
                    f"Bronze payload_json corrupted: {exc}"
                ) from exc
    return len(actual), nested_count


def _put_verified(store: ObjectStore, key: str, data: bytes, content_type: str) -> str:
    """Write object with immutability guarantee; return sha256 of written bytes."""
    data_hash = _sha256(data)
    existing = store.get(key)
    if existing is not None:
        if _sha256(existing) != data_hash:
            raise FileExistsError(f"immutable object differs: {key}")
        return data_hash
    store.put(key, data, content_type)
    readback = store.get(key)
    if readback is None or _sha256(readback) != data_hash:
        raise BronzeIntegrityError(f"object readback failed: {key}")
    return data_hash


def _load_manifest(data: bytes) -> dict:
    try:
        manifest = json.loads(data)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise BronzeIntegrityError(f"existing manifest is corrupted: {exc}") from exc
    if not isinstance(manifest, dict):
        raise BronzeIntegrityError("existing manifest is corrupted: not an object")
    return manifest


def _manifest_parquet_keys(manifest: dict) -> list[str]:
    keys = manifest.get("parquet_keys")
    if keys is None:
        keys = [manifest.get("parquet_key")]
    if not isinstance(keys, list) or not keys:
        raise BronzeIntegrityError("existing Bronze manifest has no parquet keys")
    if any(not isinstance(key, str) or not key for key in keys):
        raise BronzeIntegrityError("existing Bronze manifest has an invalid object key")
    return keys


def _parquet_prefixes(
    bucket_prefix: str, source_id: str, record_type: str
) -> tuple[str, ...]:
    source_prefix = f"{bucket_prefix}/{source_id}"
    record_prefix = f"{source_prefix}/{record_type}"
    if source_id == "google_trends":
        return source_prefix, record_prefix
    if source_id == "tourism_events":
        return (source_prefix,)
    return (record_prefix,)


def _validate_saved_key(key: str, parquet_prefixes: tuple[str, ...], batch_id: str) -> None:
    roots = "|".join(re.escape(prefix) for prefix in parquet_prefixes)
    pattern = (
        rf"(?:{roots})/ingest_date=\d{{4}}-\d{{2}}-\d{{2}}"
        rf"/batch_id={re.escape(batch_id)}/part-\d{{5,}}\.parquet"
    )
    if re.fullmatch(pattern, key) is None:
        raise BronzeIntegrityError("existing Bronze manifest has an invalid object key")


def publish_bronze(
    store: ObjectStore,
    result,
    *,
    bucket_prefix: str = "bronze",
    ingest_date: date | None = None,
    fail_after_staging: bool = False,
    shard_size: int = SHARD_ROW_LIMIT,
) -> PublicationResult:
    """Publish an already validated batch, idempotently and without deletes."""
    if result.rejected_records:
        raise BronzeWriteError("cannot publish a batch containing rejected records")
    if (
        isinstance(shard_size, bool)
        or not isinstance(shard_size, int)
        or shard_size < 1
    ):
        raise BronzeWriteError("shard_size must be a positive integer")
    _validate_identifier(result.source_id, "source_id")
    _validate_identifier(result.record_type, "record_type")
    _validate_bucket_prefix(bucket_prefix)
    _validate_batch_id(result.batch_id)

    source_id = result.source_id
    record_type = result.record_type
    nested_field = result.nested_field
    day = (ingest_date or datetime.now(timezone.utc).date()).isoformat()
    parquet_prefixes = _parquet_prefixes(bucket_prefix, source_id, record_type)
    base = f"{parquet_prefixes[0]}/ingest_date={day}/batch_id={result.batch_id}"
    manifest_key = f"{bucket_prefix}/_manifests/{source_id}/{result.batch_id}.json"

    existing = store.get(manifest_key)
    if existing is not None:
        manifest = _load_manifest(existing)
        if (
            manifest.get("status") != "success"
            or manifest.get("source_id") != source_id
            or manifest.get("record_type") != record_type
            or manifest.get("batch_id") != result.batch_id
            or manifest.get("input_sha256") != result.input_sha256
            or manifest.get("contract_version") != CONTRACT_VERSION
            or manifest.get("schema_version") != SCHEMA_VERSION
        ):
            raise BronzeWriteError("existing Bronze manifest identity/status conflicts")
        saved_keys = _manifest_parquet_keys(manifest)
        saved_shard_size = manifest.get("shard_row_limit", shard_size)
        if (
            isinstance(saved_shard_size, bool)
            or not isinstance(saved_shard_size, int)
            or saved_shard_size < 1
        ):
            raise BronzeIntegrityError(
                "existing Bronze manifest shard_row_limit is invalid"
            )
        shards = _shard_rows(result.rows, saved_shard_size)
        if len(saved_keys) != len(shards):
            raise BronzeIntegrityError(
                "existing Bronze manifest shard count mismatch"
            )
        total_rows = 0
        total_nested = 0
        for key, rows in zip(saved_keys, shards, strict=True):
            _validate_saved_key(key, parquet_prefixes, result.batch_id)
            data = store.get(key)
            if data is None:
                raise BronzeIntegrityError(
                    "published Bronze Parquet is missing; no success reported"
                )
            row_count, nested_count = _verify_parquet(data, rows, nested_field)
            total_rows += row_count
            total_nested += nested_count
        if (
            (total_rows, total_nested)
            != (result.accepted_records, result.nested_review_count)
            or (total_rows, total_nested)
            != (manifest.get("row_count"), manifest.get("nested_review_count"))
            or manifest.get("payload_hashes") != [r.payload_hash for r in result.rows]
        ):
            raise BronzeWriteError(
                "existing Bronze manifest/count reconciliation failed"
            )
        return PublicationResult(
            batch_id=result.batch_id,
            status="already_published",
            parquet_key=saved_keys[0],
            manifest_key=manifest_key,
            row_count=total_rows,
            nested_review_count=total_nested,
            payload_hashes=tuple(r.payload_hash for r in result.rows),
            parquet_keys=tuple(saved_keys),
        )

    shards = _shard_rows(result.rows, shard_size)
    parquet_keys = [
        f"{base}/part-{index:05d}.parquet" for index in range(len(shards))
    ]
    staging_keys = [
        f"{base}/_staging/part-{index:05d}.parquet" for index in range(len(shards))
    ]

    shard_bytes: list[bytes] = []
    for index, rows in enumerate(shards):
        staged, final = store.get(staging_keys[index]), store.get(parquet_keys[index])
        for saved in (staged, final):
            if saved is not None:
                _verify_parquet(saved, rows, nested_field)
        if staged is not None and final is not None and staged != final:
            raise BronzeIntegrityError("staging/final immutable Bronze bytes differ")
        data = final if final is not None else staged
        if data is None:
            data = _parquet_bytes(rows)
        shard_bytes.append(data)

    for index, data in enumerate(shard_bytes):
        _put_verified(store, staging_keys[index], data, PARQUET_CONTENT_TYPE)
    if fail_after_staging:
        raise RuntimeError("simulated failure after staging")

    total_rows = 0
    total_nested = 0
    for index, rows in enumerate(shards):
        row_count, nested_count = _verify_parquet(
            store.get(staging_keys[index]), rows, nested_field
        )
        total_rows += row_count
        total_nested += nested_count
    if (total_rows, total_nested) != (
        result.accepted_records,
        result.nested_review_count,
    ):
        raise BronzeIntegrityError("Bronze count reconciliation failed")

    for index, data in enumerate(shard_bytes):
        _put_verified(store, parquet_keys[index], data, PARQUET_CONTENT_TYPE)
        _verify_parquet(store.get(parquet_keys[index]), shards[index], nested_field)

    first_rows = pq.read_table(BytesIO(shard_bytes[0])).to_pylist()
    manifest = {
        "source_id": source_id,
        "record_type": record_type,
        "batch_id": result.batch_id,
        "contract_version": CONTRACT_VERSION,
        "schema_version": SCHEMA_VERSION,
        "status": "success",
        "input_sha256": result.input_sha256,
        "ingested_at": (
            first_rows[0]["ingested_at"].isoformat()
            if first_rows
            else datetime.now(timezone.utc).isoformat()
        ),
        "row_count": total_rows,
        "nested_review_count": total_nested,
        "parquet_key": parquet_keys[0],
        "parquet_keys": parquet_keys,
        "shard_row_limit": shard_size,
        "shards": [
            {
                "key": key,
                "row_count": len(rows),
                "payload_hashes": [row.payload_hash for row in rows],
            }
            for key, rows in zip(parquet_keys, shards, strict=True)
        ],
        "payload_hashes": [row.payload_hash for row in result.rows],
        "schema": str(BRONZE_SCHEMA),
        "staging_key": staging_keys[0],
        "staging_keys": staging_keys,
    }
    manifest_bytes = json.dumps(manifest, ensure_ascii=False, sort_keys=True).encode()
    _put_verified(store, manifest_key, manifest_bytes, MANIFEST_CONTENT_TYPE)

    return PublicationResult(
        batch_id=result.batch_id,
        status="published",
        parquet_key=parquet_keys[0],
        manifest_key=manifest_key,
        row_count=total_rows,
        nested_review_count=total_nested,
        payload_hashes=tuple(row.payload_hash for row in result.rows),
        parquet_keys=tuple(parquet_keys),
    )


def publish_bronze_stream(
    store: ObjectStore,
    batches,
    *,
    source_id: str,
    record_type: str,
    batch_id: str,
    input_sha256: str,
    ingested_at: str,
    metadata: dict,
    fail_after_shard: int | None = None,
) -> dict:
    """Publish bounded batches with the same v2 envelope and success boundary.

    The caller supplies a stable collection timestamp and deterministic rows so
    interrupted publications can reuse immutable staging objects on retry.
    """
    _validate_identifier(source_id, "source_id")
    _validate_identifier(record_type, "record_type")
    _validate_batch_id(batch_id)
    reserved = {
        "source_id",
        "record_type",
        "batch_id",
        "input_sha256",
        "ingested_at",
        "contract_version",
        "schema_version",
        "status",
        "row_count",
        "nested_review_count",
        "payload_hashes",
        "parquet_key",
        "parquet_keys",
        "shards",
        "schema",
        "staging_key",
        "staging_keys",
        "shard_row_limit",
    }
    if reserved.intersection(metadata):
        raise BronzeWriteError("Extra metadata cannot replace Bronze contract fields")
    day = datetime.fromisoformat(ingested_at).date().isoformat()
    base = f"bronze/{source_id}/{record_type}/ingest_date={day}/batch_id={batch_id}"
    manifest_key = f"bronze/_manifests/{source_id}/{batch_id}.json"
    existing = store.get(manifest_key)
    if existing is not None:
        manifest = _load_manifest(existing)
        if any(
            manifest.get(k) != v
            for k, v in {
                "status": "success",
                "source_id": source_id,
                "record_type": record_type,
                "batch_id": batch_id,
                "input_sha256": input_sha256,
                "contract_version": CONTRACT_VERSION,
                "schema_version": SCHEMA_VERSION,
            }.items()
        ):
            raise BronzeIntegrityError("Existing streaming publication conflicts")
        hashes = []
        for shard in manifest["shards"]:
            _validate_saved_key(
                shard["key"], (f"bronze/{source_id}/{record_type}",), batch_id
            )
            data = store.get(shard["key"])
            if data is None or _sha256(data) != shard["sha256"]:
                raise BronzeIntegrityError("Published shard is missing or corrupted")
            table = pq.read_table(BytesIO(data))
            if table.schema != BRONZE_SCHEMA or len(table) != shard["row_count"]:
                raise BronzeIntegrityError("Published shard schema/count differs")
            hashes.extend(table.column("payload_hash").to_pylist())
        if hashes != manifest["payload_hashes"] or len(hashes) != manifest["row_count"]:
            raise BronzeIntegrityError("Published manifest counts/hashes differ")
        return {
            **manifest,
            "publication_status": "already_published",
            "manifest_key": manifest_key,
        }

    shards, hashes, staging_keys = [], [], []
    row_count, shard_limit = 0, 0
    for index, batch in enumerate(batches):
        rows = tuple(batch)
        if not rows:
            continue
        for position, row in enumerate(rows, row_count):
            if (
                row.source_row_index != position
                or row.source_id != source_id
                or row.record_type != record_type
                or row.batch_id != batch_id
                or _sha256(row.payload_json.encode()) != row.payload_hash
            ):
                raise BronzeIntegrityError("Streaming row identity/hash differs")
        shard_limit = max(shard_limit, len(rows))
        final = f"{base}/part-{index:05d}.parquet"
        staging = f"{base}/_staging/part-{index:05d}.parquet"
        data = store.get(final)
        if data is None:
            data = store.get(staging)
        if data is None:
            data = _parquet_bytes(rows)
        _verify_parquet(data, rows, None)
        _put_verified(store, staging, data, PARQUET_CONTENT_TYPE)
        if fail_after_shard == index + 1:
            raise RuntimeError(
                f"Requested interruption after staging shard {index + 1}"
            )
        checksum = _put_verified(store, final, data, PARQUET_CONTENT_TYPE)
        shards.append({"key": final, "sha256": checksum, "row_count": len(rows)})
        hashes.extend(row.payload_hash for row in rows)
        staging_keys.append(staging)
        row_count += len(rows)
    if not row_count:
        raise BronzeWriteError("Refusing an empty streaming publication")
    # Metadata may contain counters filled by the streaming extractor.
    manifest = {
        **metadata,
        "source_id": source_id,
        "record_type": record_type,
        "batch_id": batch_id,
        "input_sha256": input_sha256,
        "ingested_at": ingested_at,
        "contract_version": CONTRACT_VERSION,
        "schema_version": SCHEMA_VERSION,
        "status": "success",
        "row_count": row_count,
        "nested_review_count": 0,
        "parquet_key": shards[0]["key"],
        "parquet_keys": [s["key"] for s in shards],
        "shards": shards,
        "payload_hashes": hashes,
        "schema": str(BRONZE_SCHEMA),
        "staging_key": staging_keys[0],
        "staging_keys": staging_keys,
        "shard_row_limit": shard_limit,
    }
    _put_verified(
        store,
        manifest_key,
        json.dumps(
            manifest,
            ensure_ascii=False,
            sort_keys=True,
        ).encode(),
        MANIFEST_CONTENT_TYPE,
    )
    return {**manifest, "publication_status": "published", "manifest_key": manifest_key}


class LocalObjectStore:
    """Filesystem object store used by tests and local dry runs."""

    def __init__(self, root: str | Path):
        self.root = Path(root).resolve()

    def _safe_key(self, key: str) -> Path:
        """Resolve key to an absolute path inside the store root."""
        target = (self.root / key).resolve()
        try:
            target.relative_to(self.root)
        except ValueError:
            raise BronzeSecurityError(
                f"object key escapes bucket prefix: {key}"
            ) from None
        return target

    def get(self, key: str) -> bytes | None:
        path = self._safe_key(key)
        return path.read_bytes() if path.exists() else None

    def put(self, key: str, data: bytes, content_type: str) -> None:
        path = self._safe_key(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            if path.read_bytes() != data:
                raise FileExistsError(f"immutable object differs: {key}")
            return
        descriptor, temp_name = tempfile.mkstemp(dir=path.parent)
        try:
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(data)
            try:
                os.link(temp_name, path)
            except FileExistsError:
                if path.read_bytes() != data:
                    raise FileExistsError(
                        f"immutable object differs: {key}"
                    ) from None
        finally:
            Path(temp_name).unlink(missing_ok=True)


class MinioObjectStore:
    def __init__(self, client, bucket: str):
        self.client = client
        self.bucket = bucket
        self.http = urllib3.PoolManager(
            timeout=urllib3.Timeout(connect=5, read=60), retries=False
        )

    def close(self) -> None:
        self.http.clear()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def get(self, key: str) -> bytes | None:
        try:
            response = self.client.get_object(self.bucket, key)
            try:
                return response.read()
            finally:
                response.close()
                response.release_conn()
        except Exception as exc:
            if exc.__class__.__name__ == "S3Error" and getattr(exc, "code", "") in {
                "NoSuchKey",
                "NoSuchObject",
            }:
                return None
            raise

    def put(self, key: str, data: bytes, content_type: str) -> None:
        existing = self.get(key)
        if existing is not None:
            if existing != data:
                raise FileExistsError(f"immutable object differs: {key}")
            return
        # Public presigned PUT plus S3 conditional creation: never overwrite an
        # object inserted by a competing caller between GET and PUT. Do not log
        # the signed URL. A failed/ambiguous request is left for manual recovery.
        url = self.client.get_presigned_url("PUT", self.bucket, key)
        try:
            response = self.http.request(
                "PUT",
                url,
                body=data,
                headers={"Content-Type": content_type, "If-None-Match": "*"},
                retries=False,
                redirect=False,
            )
        except Exception:
            raise RuntimeError("immutable object PUT outcome is unknown") from None
        try:
            if response.status == 412:
                if self.get(key) != data:
                    raise FileExistsError(f"immutable object differs: {key}")
            elif not 200 <= response.status < 300:
                raise RuntimeError(
                    f"immutable object PUT failed: HTTP {response.status}"
                )
        finally:
            response.release_conn()


__all__ = [
    "BRONZE_SCHEMA",
    "BronzeIntegrityError",
    "BronzeSecurityError",
    "BronzeWriteError",
    "LocalObjectStore",
    "MinioObjectStore",
    "PublicationResult",
    "SHARD_ROW_LIMIT",
    "publish_bronze",
    "publish_bronze_stream",
]
