"""Blog JSONL observations in the shared immutable Bronze contract."""

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from .adapters import (
    BronzeAdapterResult,
    BronzeRow,
    ValidationIssue,
    _ingested_timestamp,
    batch_id_for,
    canonical_json,
    payload_hash,
)
from .json_snapshot import _reject_duplicate_keys

VERSION = "blog-observation-v1"
REQUIRED = {
    "destination",
    "province_id",
    "destination_id",
    "query",
    "search_url",
    "rank",
    "url",
    "title",
    "html",
    "html_format",
    "text",
    "published_at",
    "crawled_at",
}


def canonical_article_url(value):
    if not isinstance(value, str):
        raise ValueError("Blog URL must be a string")
    parsed = urlsplit(value.strip())
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.port
    ):
        raise ValueError("Blog URL must be an absolute HTTP(S) URL")
    query = urlencode(
        [
            (k, v)
            for k, v in parse_qsl(parsed.query, keep_blank_values=True)
            if not k.lower().startswith("utm_") and k.lower() not in {"fbclid", "gclid"}
        ]
    )
    return urlunsplit(
        (
            parsed.scheme,
            parsed.hostname.lower(),
            parsed.path.rstrip("/") or "/",
            query,
            "",
        )
    )


def timestamp(value):
    if not isinstance(value, str):
        raise ValueError("Blog timestamp must be an ISO string with timezone")
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError("Blog timestamp must include a timezone")
    return result.astimezone(timezone.utc)


def observation_id(record):
    identity = [
        canonical_article_url(record["url"]),
        record["province_id"],
        record["destination_id"],
    ]
    return "sha256:" + hashlib.sha256(canonical_json(identity).encode()).hexdigest()


def snapshot_inventory(path):
    root = Path(path).resolve(strict=True)
    if not root.is_dir():
        raise ValueError("Blog input must be a directory")
    files = sorted(root.glob("*/*.jsonl"))
    if not files:
        raise ValueError("Blog input requires province/destination.jsonl files")
    inventory = []
    for file in files:
        if not file.is_file() or not file.resolve().is_relative_to(root):
            raise ValueError("Blog file must remain inside its input directory")
        raw = file.read_bytes()
        inventory.append(
            {
                "path": file.relative_to(root).as_posix(),
                "sha256": hashlib.sha256(raw).hexdigest(),
            }
        )
    return inventory


def validate_record(record):
    if not isinstance(record, dict) or REQUIRED - record.keys():
        raise ValueError("Blog record lacks required raw fields")
    for key in ("destination", "province_id", "query", "title", "text"):
        if not isinstance(record[key], str) or not record[key].strip():
            raise ValueError(f"Blog {key} must be a nonempty string")
    if record["destination_id"] is not None and (
        type(record["destination_id"]) is not int or record["destination_id"] <= 0
    ):
        raise ValueError("Blog destination_id must be a positive integer or NULL")
    if type(record["rank"]) is not int or record["rank"] <= 0:
        raise ValueError("Blog rank must be positive")
    if not isinstance(record["html"], str) or not record["html"].strip():
        raise ValueError("Blog HTML must be nonempty")
    if record["html_format"] != "article-elements-v1":
        raise ValueError("Unsupported blog html_format")
    canonical_article_url(record["url"])
    canonical_article_url(record["search_url"])
    timestamp(record["crawled_at"])
    if record["published_at"] is not None:
        timestamp(record["published_at"])


def adapt_blog(path, *, ingested_at=None):
    root = Path(path).resolve()
    inventory = snapshot_inventory(root)
    raw_input = canonical_json(inventory).encode()
    logic = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    batch = batch_id_for(raw_input, "blog", f"{VERSION}:{logic}")
    ingested = _ingested_timestamp(ingested_at)
    rows, warnings, errors = [], [], []
    position = 0
    for item in inventory:
        file = root / item["path"]
        raw = file.read_bytes()
        if hashlib.sha256(raw).hexdigest() != item["sha256"]:
            raise ValueError("Blog raw changed during import")
        if not raw.strip():
            warnings.append(ValidationIssue("empty_blog_file", item["path"], position))
        for line_number, line in enumerate(raw.decode("utf-8-sig").splitlines(), 1):
            if not line.strip():
                continue
            position += 1
            try:
                record = json.loads(line, object_pairs_hook=_reject_duplicate_keys)
                validate_record(record)
                if record["province_id"] != file.parent.name:
                    raise ValueError("Blog province_id differs from its directory")
                encoded = canonical_json(record)
                rows.append(
                    BronzeRow(
                        source_row_index=position - 1,
                        source_id="blog",
                        record_type="article_observation",
                        source_record_id=observation_id(record),
                        source_uri=canonical_article_url(record["url"]),
                        batch_id=batch,
                        ingested_at=ingested,
                        source_collected_at_raw=record["crawled_at"],
                        source_file=str(file),
                        payload_hash=payload_hash(record),
                        payload_json=encoded,
                    )
                )
            except (ValueError, TypeError, KeyError) as exc:
                errors.append(
                    ValidationIssue(
                        "invalid_blog_record",
                        f"{item['path']}:{line_number}: {exc}",
                        position - 1,
                    )
                )
    if snapshot_inventory(root) != inventory:
        raise ValueError("Blog file inventory changed during import")
    return BronzeAdapterResult(
        source_id="blog",
        record_type="article_observation",
        nested_field=None,
        source_file=str(root),
        input_records=position,
        accepted_records=len(rows),
        rejected_records=len(errors),
        nested_review_count=0,
        warnings=tuple(warnings),
        errors=tuple(errors),
        batch_id=batch,
        input_sha256=hashlib.sha256(raw_input).hexdigest(),
        rows=tuple(rows),
    )
