"""Source-aligned Bronze adapters for TripAdvisor, Foody, TikTok and Vexere.

This module performs validation and materializes in-memory Bronze rows only;
it deliberately has no object-store or Parquet side effects.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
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
        """Source-neutral name for the existing Bronze nested count."""
        return self.nested_review_count


def canonical_json(value: Any) -> str:
    """Return RFC 8785 canonical JSON as a Unicode string."""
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


def _tripadvisor_identity(record, position):
    for field, code in (
        ("record_id", "invalid_record_id"),
        ("source_url", "invalid_source_url"),
    ):
        if not isinstance(record[field], str) or not record[field]:
            return None, [
                ValidationIssue(code, f"{field} must be non-empty string", position)
            ]
    reviews = record["reviews"]
    if not isinstance(reviews, list) or any(
        not isinstance(item, dict) for item in reviews
    ):
        return None, [
            ValidationIssue(
                "invalid_reviews", "reviews must be an array of objects", position
            )
        ]
    return record["record_id"], []


def adapt_tripadvisor(
    path: str | Path,
    *,
    ingested_at: datetime | None = None,
) -> BronzeAdapterResult:
    def warnings(record, position):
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
        warnings,
        ingested_at=ingested_at,
        collected_fields=("scraped_at",),
        duplicate_code="duplicate_record_id",
        validate_identity_first=True,
    )


def _run(
    path,
    source_id,
    record_type,
    required,
    nested_field,
    identity,
    collected,
    *,
    ingested_at=None,
    collected_fields=("crawl_time", "crawl_date"),
    duplicate_code="duplicate_source_id",
    validate_identity_first=False,
) -> BronzeAdapterResult:
    records, raw = read_json_snapshot(path)
    batch = batch_id_for(raw, source_id, f"{source_id}-adapter-v1")
    ingested = (
        (ingested_at or datetime.now(timezone.utc))
        .astimezone(timezone.utc)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )
    warnings, errors, rows = [], [], []
    seen = {}
    nested_count = 0
    for position, record in enumerate(records):
        missing = sorted(required - record.keys())
        if missing:
            errors.append(
                ValidationIssue("missing_required_field", ", ".join(missing), position)
            )
            continue
        source_key, key_warnings = (None, [])
        if validate_identity_first:
            source_key, key_warnings = identity(record, position)
            if source_key is None:
                errors.extend(key_warnings)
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
            continue
        if not validate_identity_first:
            source_key, key_warnings = identity(record, position)
        warnings.extend(key_warnings)
        if source_key is None:
            errors.append(
                ValidationIssue(
                    "missing_source_identity", "no usable source identity", position
                )
            )
            continue
        if source_key in seen:
            warnings.append(
                ValidationIssue(
                    duplicate_code,
                    f"duplicates position {seen[source_key]}",
                    position,
                )
            )
        else:
            seen[source_key] = position
        warnings.extend(collected(record, position))
        nested_count += len(nested) if nested_field else 0
        rows.append(
            BronzeRow(
                source_row_index=position,
                source_id=source_id,
                record_type=record_type,
                source_record_id=source_key,
                source_uri=record.get("source_url"),
                batch_id=batch,
                ingested_at=ingested,
                source_collected_at_raw=next(
                    (record[field] for field in collected_fields if field in record),
                    None,
                ),
                source_file=str(Path(path)),
                payload_hash=payload_hash(record),
                payload_json=canonical_json(record),
            )
        )
    return BronzeAdapterResult(
        source_id=source_id,
        record_type=record_type,
        nested_field=nested_field,
        source_file=str(Path(path)),
        input_records=len(records),
        accepted_records=len(rows),
        rejected_records=len(errors),
        nested_review_count=nested_count,
        warnings=tuple(warnings),
        errors=tuple(errors),
        rows=tuple(rows),
        input_sha256=hashlib.sha256(raw).hexdigest(),
        batch_id=batch,
    )


def _foody_identity(record, position):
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


def adapt_foody(path):
    def warnings(record, position):
        result = []
        for field in ("rating_avg", "rating_price", "price_min", "price_max"):
            value = record.get(field)
            if isinstance(value, (int, float)) and value < 0:
                result.append(ValidationIssue("suspicious_value", field, position))
        return result

    return _run(path, "foody", "restaurant", {"name"}, None, _foody_identity, warnings)


def _tiktok_identity(record, position):
    value = record.get("video_id")
    if not isinstance(value, str) or not value:
        return None, [ValidationIssue("missing_video_id", "video_id missing", position)]
    return value, []


def adapt_tiktok(path):
    def warnings(record, position):
        result = []
        comments = record.get("comments", [])
        if record.get("comment_count") != len(comments):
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
        warnings,
    )


def _vexere_identity(record, position):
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


def adapt_vexere(path):
    def warnings(record, position):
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
        path, "vexere", "transport_offer", required, None, _vexere_identity, warnings
    )
