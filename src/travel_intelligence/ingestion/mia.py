"""MIA JSONL observations in the shared Bronze envelope."""

import hashlib
import json
from pathlib import Path

from .adapters import (
    BronzeAdapterResult,
    BronzeRow,
    ValidationIssue,
    _ingested_timestamp,
    batch_id_for,
    canonical_json,
)
from .blog import canonical_article_url
from .json_snapshot import _reject_duplicate_keys


def fingerprint(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def validate(record):
    url = canonical_article_url(record["source_url"])
    if (
        not record["title"].strip()
        or not record["province_id"]
        or type(record["destination_id"]) is not int
    ):
        raise ValueError("Missing title or geography")
    sections = record["sections"]
    if (
        not isinstance(sections, list)
        or not sections
        or not isinstance(record["images"], list)
    ):
        raise ValueError("Expected sections and images arrays")
    for section in sections:
        if not isinstance(section["content"], str) or not isinstance(
            section["section_title"], (str, type(None))
        ):
            raise ValueError("Invalid MIA section")
    files = set()
    for image in record["images"]:
        index = image["section"]
        if index is not None and (
            type(index) is not int or not 1 <= index <= len(sections)
        ):
            raise ValueError("Unknown image section")
        file = Path(image["file"])
        if (
            file.is_absolute()
            or ".." in file.parts
            or not file.name
            or file in files
            or not image["url"]
        ):
            raise ValueError("Invalid or duplicate image reference")
        files.add(file)
    return url


def adapt_mia(path, *, ingested_at=None):
    path = Path(path).resolve()
    digest = fingerprint(path)
    batch = batch_id_for(digest.encode(), "mia", fingerprint(Path(__file__)))
    ingested = _ingested_timestamp(ingested_at)
    rows, errors, seen = [], [], set()
    with path.open(encoding="utf-8-sig") as stream:
        for i, line in enumerate(stream):
            if not line.strip():
                continue
            try:
                record = json.loads(line, object_pairs_hook=_reject_duplicate_keys)
                url = validate(record)
                if url in seen:
                    raise ValueError("Duplicate article URL")
                seen.add(url)
                payload = canonical_json(record)
                rows.append(
                    BronzeRow(
                        source_row_index=i,
                        source_id="mia",
                        record_type="article_observation",
                        source_record_id=url,
                        source_uri=url,
                        batch_id=batch,
                        ingested_at=ingested,
                        source_collected_at_raw=None,
                        source_file=str(path),
                        payload_json=payload,
                        payload_hash=hashlib.sha256(payload.encode()).hexdigest(),
                    )
                )
            except (TypeError, ValueError, KeyError, AttributeError) as exc:
                errors.append(
                    ValidationIssue("invalid_mia_record", f"Line {i + 1}: {exc}", i)
                )
    if fingerprint(path) != digest:
        raise ValueError("MIA file changed during import")
    return BronzeAdapterResult(
        source_id="mia",
        record_type="article_observation",
        nested_field=None,
        source_file=str(path),
        input_records=len(rows) + len(errors),
        accepted_records=len(rows),
        rejected_records=len(errors),
        nested_review_count=0,
        warnings=(),
        errors=tuple(errors),
        batch_id=batch,
        input_sha256=digest,
        rows=tuple(rows),
    )
