"""Source-aligned Bronze adapters for collector JSON snapshots.

This module performs validation and materializes in-memory Bronze rows only;
it deliberately has no object-store or Parquet side effects.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import rfc8785

from .json_snapshot import read_json_snapshot

CANONICAL_JSON_VERSION = "canonical-json-v1"
CONTRACT_VERSION = "bronze-contract-v2"


@dataclass(frozen=True)
class ValidationIssue:
    code: str
    message: str
    record_position: int


IdentityResult = tuple[str | None, list[ValidationIssue]]
IdentityFn = Callable[[dict[str, Any], int], IdentityResult]
WarningsFn = Callable[[dict[str, Any], int], list[ValidationIssue]]


@dataclass(frozen=True)
class BronzeRow:
    source_row_index: int
    source_id: str
    record_type: str
    source_record_id: str
    source_uri: str | None
    batch_id: str
    ingested_at: str
    source_collected_at_raw: str | None
    source_file: str
    payload_hash: str
    payload_json: str


@dataclass(frozen=True)
class BronzeAdapterResult:
    source_id: str
    record_type: str
    nested_field: str | None
    source_file: str
    input_records: int
    accepted_records: int
    rejected_records: int
    nested_review_count: int
    warnings: tuple[ValidationIssue, ...]
    errors: tuple[ValidationIssue, ...]
    batch_id: str
    input_sha256: str
    rows: tuple[BronzeRow, ...]

    @property
    def nested_record_count(self) -> int:
        return self.nested_review_count


def canonical_json(value: Any) -> str:
    return rfc8785.dumps(value).decode("utf-8")


def payload_hash(payload: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


def batch_id_for(
    raw_input: bytes,
    source_id: str,
    adapter_version: str,
    *,
    contract_version: str = CONTRACT_VERSION,
) -> str:
    parts = (raw_input, CANONICAL_JSON_VERSION, contract_version, adapter_version)
    digest_input = b"\n".join(
        part if isinstance(part, bytes) else part.encode("utf-8") for part in parts
    )
    digest = hashlib.sha256(digest_input).hexdigest()
    return f"b_{source_id}_{digest}"


def _tripadvisor_identity(
    record: dict[str, Any], position: int
) -> IdentityResult:
    for field, code in (
        ("record_id", "invalid_record_id"),
        ("source_url", "invalid_source_url"),
    ):
        if not isinstance(record[field], str) or not record[field]:
            return None, [
                ValidationIssue(code, f"{field} must be non-empty string", position)
            ]
    return record["record_id"], []


def adapt_tripadvisor(
    path: str | Path,
    *,
    ingested_at: datetime | None = None,
) -> BronzeAdapterResult:
    def extra_warnings(record: dict[str, Any], position: int) -> list[ValidationIssue]:
        if record.get("status") in {"partial", "blocked"}:
            return [ValidationIssue("crawler_status", str(record["status"]), position)]
        return []

    return _run(
        path,
        "tripadvisor",
        "place",
        {"record_id", "source_url", "reviews"},
        "reviews",
        _tripadvisor_identity,
        extra_warnings,
        ingested_at=ingested_at,
        collected_fields=("scraped_at",),
        duplicate_code="duplicate_record_id",
        validate_identity_first=True,
    )


def _run(
    path: str | Path,
    source_id: str,
    record_type: str,
    required: set[str],
    nested_field: str | None,
    identity: IdentityFn,
    extra_warnings: WarningsFn,
    *,
    ingested_at: datetime | None = None,
    collected_fields: tuple[str, ...] = ("crawl_time", "crawl_date"),
    duplicate_code: str = "duplicate_source_id",
    validate_identity_first: bool = False,
    reject_duplicate_ids: bool = False,
    adapter_version: str | None = None,
) -> BronzeAdapterResult:
    records, raw = read_json_snapshot(path)
    batch = batch_id_for(raw, source_id, adapter_version or f"{source_id}-adapter-v1")
    ingested = _ingested_timestamp(ingested_at)
    source_file = str(Path(path).resolve())
    warnings: list[ValidationIssue] = []
    errors: list[ValidationIssue] = []
    rows: list[BronzeRow] = []
    seen: dict[str, int] = {}
    nested_count = 0
    rejected = 0
    for position, record in enumerate(records):
        missing = sorted(required - record.keys())
        if missing:
            errors.append(
                ValidationIssue("missing_required_field", ", ".join(missing), position)
            )
            rejected += 1
            continue
        if validate_identity_first:
            source_key, key_warnings, identity_error = _safe_identity(
                identity, record, position
            )
            if identity_error is not None:
                errors.append(identity_error)
                rejected += 1
                continue
            if source_key is None:
                _record_identity_failure(errors, key_warnings, position)
                rejected += 1
                continue
        nested = record.get(nested_field)
        if nested_field and (
            not isinstance(nested, list) or any(not isinstance(x, dict) for x in nested)
        ):
            errors.append(
                ValidationIssue(
                    "invalid_nested_records",
                    f"{nested_field} must be an array of objects",
                    position,
                )
            )
            rejected += 1
            continue
        if not validate_identity_first:
            source_key, key_warnings, identity_error = _safe_identity(
                identity, record, position
            )
            if identity_error is not None:
                errors.append(identity_error)
                rejected += 1
                continue
            if source_key is None:
                _record_identity_failure(errors, key_warnings, position)
                rejected += 1
                continue
        assert source_key is not None
        warnings.extend(key_warnings)
        if source_key in seen:
            issue = ValidationIssue(
                duplicate_code, f"duplicates position {seen[source_key]}", position
            )
            if reject_duplicate_ids:
                errors.append(issue)
                rejected += 1
                continue
            warnings.append(issue)
        warnings.extend(extra_warnings(record, position))
        try:
            payload_json = canonical_json(record)
        except (TypeError, ValueError) as exc:
            errors.append(
                ValidationIssue(
                    "invalid_payload",
                    f"record cannot be canonicalized: {exc}",
                    position,
                )
            )
            rejected += 1
            continue
        nested_count += len(nested) if nested_field else 0
        rows.append(
            BronzeRow(
                source_row_index=position,
                source_id=source_id,
                record_type=record_type,
                source_record_id=source_key,
                source_uri=_as_optional_str(record.get("source_url")),
                batch_id=batch,
                ingested_at=ingested,
                source_collected_at_raw=_first_str(record, collected_fields),
                source_file=source_file,
                payload_hash=hashlib.sha256(payload_json.encode("utf-8")).hexdigest(),
                payload_json=payload_json,
            )
        )
        seen.setdefault(source_key, position)
    return BronzeAdapterResult(
        source_id=source_id,
        record_type=record_type,
        nested_field=nested_field,
        source_file=source_file,
        input_records=len(records),
        accepted_records=len(rows),
        rejected_records=rejected,
        nested_review_count=nested_count,
        warnings=tuple(warnings),
        errors=tuple(errors),
        rows=tuple(rows),
        input_sha256=hashlib.sha256(raw).hexdigest(),
        batch_id=batch,
    )


def _safe_identity(
    identity: IdentityFn, record: dict[str, Any], position: int
) -> tuple[str | None, list[ValidationIssue], ValidationIssue | None]:
    try:
        source_key, key_warnings = identity(record, position)
    except (TypeError, ValueError) as exc:
        return (
            None,
            [],
            ValidationIssue(
                "invalid_payload",
                f"identity cannot be canonicalized: {exc}",
                position,
            ),
        )
    return source_key, key_warnings, None


def _record_identity_failure(
    errors: list[ValidationIssue],
    key_warnings: list[ValidationIssue],
    position: int,
) -> None:
    if key_warnings:
        errors.extend(key_warnings)
    else:
        errors.append(
            ValidationIssue(
                "missing_source_identity", "no usable source identity", position
            )
        )


def _as_optional_str(value: Any) -> str | None:
    return value if isinstance(value, str) else None


def _first_str(record: dict[str, Any], fields: tuple[str, ...]) -> str | None:
    for field in fields:
        value = record.get(field)
        if isinstance(value, str) and value:
            return value
    return None


def _ingested_timestamp(ingested_at: datetime | None) -> str:
    if ingested_at is None:
        timestamp = datetime.now(timezone.utc)
    elif ingested_at.tzinfo is None or ingested_at.utcoffset() is None:
        timestamp = ingested_at.replace(tzinfo=timezone.utc)
    else:
        timestamp = ingested_at.astimezone(timezone.utc)
    return timestamp.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _foody_identity(record: dict[str, Any], position: int) -> IdentityResult:
    name = record.get("name")
    if not isinstance(name, str) or not name.strip():
        return None, [
            ValidationIssue(
                "missing_name", "name must be a non-empty string", position
            )
        ]
    url = record.get("source_url")
    if isinstance(url, str) and url:
        return url, []
    fallback = hashlib.sha256(
        canonical_json(
            {k: record.get(k) for k in ("name", "address", "province")}
        ).encode()
    ).hexdigest()
    return fallback, [
        ValidationIssue(
            "identity_fallback", "source_url missing; stable-field hash used", position
        )
    ]


def adapt_foody(path: str | Path) -> BronzeAdapterResult:
    def extra_warnings(record: dict[str, Any], position: int) -> list[ValidationIssue]:
        result = []
        for field in ("rating_avg", "rating_price", "price_min", "price_max"):
            value = record.get(field)
            if isinstance(value, (int, float)) and value < 0:
                result.append(ValidationIssue("suspicious_value", field, position))
        return result

    return _run(
        path, "foody", "restaurant", {"name"}, None, _foody_identity, extra_warnings
    )


def _tiktok_identity(record: dict[str, Any], position: int) -> IdentityResult:
    value = record.get("video_id")
    if not isinstance(value, str) or not value:
        return None, [ValidationIssue("missing_video_id", "video_id missing", position)]
    return value, []


def adapt_tiktok(path: str | Path) -> BronzeAdapterResult:
    def extra_warnings(record: dict[str, Any], position: int) -> list[ValidationIssue]:
        result = []
        comments = record.get("comments", [])
        count = record.get("comment_count")
        if count is not None and count != len(comments):
            result.append(
                ValidationIssue(
                    "comment_count_mismatch",
                    "source count differs from collected array",
                    position,
                )
            )
        for comment in comments:
            if not comment.get("comment_id"):
                result.append(
                    ValidationIssue(
                        "missing_comment_id", "nested comment ID missing", position
                    )
                )
        return result

    return _run(
        path,
        "tiktok",
        "video",
        {"video_id", "comments"},
        "comments",
        _tiktok_identity,
        extra_warnings,
    )


def _vexere_identity(record: dict[str, Any], position: int) -> IdentityResult:
    fields = (
        "origin",
        "destination",
        "operator_name",
        "transport_type",
        "vehicle_type",
        "departure_time",
        "arrival_time",
        "crawl_date",
        "price_vnd",
        "source_url",
    )
    value = hashlib.sha256(
        canonical_json({key: record.get(key) for key in fields}).encode()
    ).hexdigest()
    return value, []


def adapt_vexere(path: str | Path) -> BronzeAdapterResult:
    def extra_warnings(record: dict[str, Any], position: int) -> list[ValidationIssue]:
        result = []
        if (
            isinstance(record.get("duration_min"), (int, float))
            and record["duration_min"] <= 0
        ):
            result.append(
                ValidationIssue(
                    "suspicious_duration", "duration_min is non-positive", position
                )
            )
        if (
            isinstance(record.get("price_vnd"), (int, float))
            and record["price_vnd"] <= 0
        ):
            result.append(
                ValidationIssue(
                    "suspicious_price", "price_vnd is non-positive", position
                )
            )
        return result

    required = {
        "origin",
        "destination",
        "operator_name",
        "departure_time",
        "arrival_time",
        "crawl_date",
    }
    return _run(
        path,
        "vexere",
        "transport_offer",
        required,
        None,
        _vexere_identity,
        extra_warnings,
    )


def _vexere_route_identity(record: dict[str, Any], position: int) -> IdentityResult:
    index = record["source_row_index"]
    digest = record["record_sha256"]
    if type(index) is not int or index < 0:
        message = "source_row_index must be a nonnegative integer"
    elif not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        message = "record_sha256 must be a lowercase SHA-256 digest"
    elif record["status"] not in ("accepted", "rejected", "unresolved"):
        message = "unsupported route decision status"
    elif any(
        not isinstance(record[key], str) or not record[key].strip()
        for key in ("basis", "review_method")
    ):
        message = "basis and review_method must be non-empty strings"
    else:
        return f"vexere:route:{index}", []
    return None, [ValidationIssue("invalid_route_decision", message, position)]


def adapt_vexere_route(path: str | Path) -> BronzeAdapterResult:
    return _run(
        path,
        "vexere",
        "route_decision",
        {"source_row_index", "record_sha256", "status", "basis", "review_method"},
        None,
        _vexere_route_identity,
        lambda _record, _position: [],
        collected_fields=(),
        reject_duplicate_ids=True,
        adapter_version="vexere-route-decision-adapter-v1",
    )


TOURISM_EVENT_TEXT_FIELDS = (
    "event_id",
    "event_name",
    "event_type",
    "province",
    "source",
    "source_url",
)


def _tourism_event_identity(record: dict[str, Any], position: int) -> IdentityResult:
    for field in TOURISM_EVENT_TEXT_FIELDS:
        value = record[field]
        if not isinstance(value, str) or not value.strip():
            return None, [
                ValidationIssue(f"invalid_{field}", "Expected nonempty text", position)
            ]

    dates = []
    for field in ("start_date", "end_date"):
        value = record[field]
        try:
            parsed = date.fromisoformat(value)
        except (TypeError, ValueError):
            parsed = None
        if parsed is None or parsed.isoformat() != value:
            return None, [
                ValidationIssue(f"invalid_{field}", "Expected YYYY-MM-DD", position)
            ]
        dates.append(parsed)
    start, end = dates
    if start > end:
        return None, [
            ValidationIssue(
                "invalid_date_range", "start_date is after end_date", position
            )
        ]

    try:
        collected_at = datetime.fromisoformat(record["crawl_time"])
    except (TypeError, ValueError):
        collected_at = None
    if collected_at is None or collected_at.utcoffset() is None:
        return None, [
            ValidationIssue(
                "invalid_crawl_time",
                "Expected an ISO timestamp with timezone",
                position,
            )
        ]
    return record["event_id"], []


def adapt_tourism_events(path: str | Path) -> BronzeAdapterResult:
    return _run(
        path,
        "tourism_events",
        "event",
        {*TOURISM_EVENT_TEXT_FIELDS, "start_date", "end_date", "crawl_time"},
        None,
        _tourism_event_identity,
        lambda *_: [],
        collected_fields=("crawl_time",),
        duplicate_code="duplicate_event_id",
        reject_duplicate_ids=True,
    )
