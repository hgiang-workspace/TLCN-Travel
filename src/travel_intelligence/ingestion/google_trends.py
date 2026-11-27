"""Validate source-aligned monthly Trends CSVs; no network or storage writes."""

from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import dataclass, replace
from datetime import date, datetime, timezone
from io import StringIO
from pathlib import Path

from .tripadvisor import BronzeRow, batch_id_for, canonical_json, payload_hash

VERSION = "google-trends-csv-v1"
COLUMNS = {
    "geo_id",
    "geo_name",
    "keyword",
    "search_geo",
    "category",
    "timezone_minutes",
    "collected_at",
    "timestamp",
    "date",
    "interest",
}


@dataclass(frozen=True)
class TrendsBatch:
    batch_id: str
    input_sha256: str
    rows: tuple[BronzeRow, ...]
    files: tuple[dict, ...]
    series: tuple[dict, ...]
    open_period_rows: int
    source_id: str = "google_trends"
    record_type: str = "monthly_interest_csv_v1"
    nested_field: None = None
    nested_review_count: int = 0
    rejected_records: int = 0

    @property
    def accepted_records(self):
        return len(self.rows)


def adapt_google_trends(directory: str | Path) -> TrendsBatch:
    """Validate raw monthly CSVs and preserve their original field values."""
    directory = Path(directory)
    paths = sorted(directory.glob("*.csv"))
    if not paths:
        raise ValueError("No CSV files found")
    snapshots = [(path, path.read_bytes()) for path in paths]
    pins = tuple(
        {"file": path.name, "sha256": hashlib.sha256(raw).hexdigest()}
        for path, raw in snapshots
    )
    manifest_bytes = canonical_json(
        {"adapter_version": VERSION, "files": pins}
    ).encode("utf-8")
    input_hash = hashlib.sha256(manifest_bytes).hexdigest()
    batch_id = batch_id_for(manifest_bytes, "google_trends", VERSION)
    ingested = datetime.now(timezone.utc).isoformat()
    rows, series = [], []
    seen_series = set()
    open_period_rows = 0

    for (path, raw), pin in zip(snapshots, pins, strict=True):
        reader = csv.DictReader(StringIO(raw.decode("utf-8-sig")))
        if (
            set(reader.fieldnames or []) != COLUMNS
            or len(reader.fieldnames or []) != len(COLUMNS)
        ):
            raise ValueError(f"Unexpected CSV columns: {path.name}")
        records = list(reader)
        if not records:
            raise ValueError(f"Empty CSV: {path.name}")
        dates = []
        context = None
        file_open = 0
        for ordinal, record in enumerate(records):
            if None in record or any(
                value is None or not value.strip() for value in record.values()
            ):
                raise ValueError(f"Missing/extra fields: {path.name}:{ordinal + 2}")
            day = date.fromisoformat(record["date"])
            collected = datetime.fromisoformat(
                record["collected_at"].replace("Z", "+00:00")
            )
            if collected.utcoffset() is None:
                raise ValueError("collected_at must include timezone")
            if day.day != 1:
                raise ValueError("Expected monthly period start")
            timestamp_day = datetime.fromtimestamp(
                int(record["timestamp"]), timezone.utc
            )
            if timestamp_day.date() != day:
                raise ValueError("Timestamp and date differ")
            if (
                not record["interest"].isdigit()
                or not 0 <= int(record["interest"]) <= 100
            ):
                raise ValueError("Interest must be an integer between 0 and 100")
            int(record["category"])
            int(record["timezone_minutes"])
            identity = tuple(record[key] for key in (
                "geo_id", "geo_name", "keyword", "search_geo", "category",
                "timezone_minutes", "collected_at",
            ))
            if context is not None and identity != context:
                raise ValueError("Multiple query/collection contexts in one CSV")
            context = identity
            if day > collected.date():
                raise ValueError("Period starts after collection date")
            period_open = (day.year, day.month) == (collected.year, collected.month)
            file_open += period_open
            dates.append(day)
            quality = [
                "REQUEST_CONTEXT_UNVERIFIED", "CROSS_SERIES_COMPARISON_DISABLED",
            ]
            if period_open:
                quality.append("PERIOD_OPEN_AT_COLLECTION")
            payload = {
                "adapter_version": VERSION,
                "source_csv_row": record,
                "source_csv_sha256": pin["sha256"],
                "source_csv_row_number": ordinal + 2,
                "input_manifest": pins if not rows else None,
                "input_manifest_sha256": input_hash,
                "request_timeframe": None, "search_property": None,
                "normalization_group": None, "source_is_partial": None,
                "period_open_at_collection": period_open,
                "quality_codes": quality,
            }
            rows.append(BronzeRow(
                source_row_index=len(rows), source_id="google_trends",
                record_type="monthly_interest_csv_v1",
                source_record_id=f"csv:{pin['sha256']}:{ordinal + 2}",
                source_uri=None, batch_id=batch_id, ingested_at=ingested,
                source_collected_at_raw=record["collected_at"],
                source_file=path.name, payload_hash=payload_hash(payload),
                payload_json=canonical_json(payload),
            ))
        months = sorted(day.year * 12 + day.month for day in dates)
        if any(b - a != 1 for a, b in zip(months, months[1:])):
            raise ValueError(f"Duplicate or missing month: {path.name}")
        if context in seen_series:
            raise ValueError("Duplicate series across files")
        seen_series.add(context)
        series.append({
            "file": path.name, "geo_id": records[0]["geo_id"],
            "geo_name": records[0]["geo_name"], "keyword": records[0]["keyword"],
            "first_month": min(dates).isoformat(),
            "last_month": max(dates).isoformat(), "rows": len(dates),
            "open_period_rows": file_open,
        })
        open_period_rows += file_open
    return TrendsBatch(
        batch_id, input_hash, tuple(rows), pins, tuple(series), open_period_rows
    )


def adapt_google_trends_verified(directory: str | Path) -> TrendsBatch:
    """Validate reconstructed query metadata against every source CSV."""
    directory = Path(directory)
    batch = adapt_google_trends(directory)

    metadata_path = directory.parent / "query_manifest.json"
    metadata_bytes = metadata_path.read_bytes()
    metadata = json.loads(metadata_bytes.decode("utf-8-sig"))

    if metadata.get("version") != "google-trends-query-manifest-v1":
        raise ValueError("Unsupported query manifest version")

    if metadata.get("normalization_scope") != (
        "single_keyword_full_requested_window"
    ):
        raise ValueError("Unexpected normalization scope")

    if metadata.get("cross_keyword_comparison_allowed") is not False:
        raise ValueError("Cross-keyword comparison must remain disabled")

    if metadata.get("query_provenance") != (
        "reconstructed_from_crawler_and_filename_hash"
    ):
        raise ValueError("Unexpected query provenance")
    if metadata.get("source_is_partial_preserved") is not False:
        raise ValueError("This CSV format did not preserve source partial flags")

    entries = metadata.get("files")
    if not isinstance(entries, list):
        raise ValueError("Query manifest files must be a list")

    lookup = {}
    for entry in entries:
        filename = entry["file"]
        if filename in lookup:
            raise ValueError("Duplicate file in query manifest")
        lookup[filename] = entry

    expected_files = {pin["file"]: pin["sha256"] for pin in batch.files}
    if set(lookup) != set(expected_files):
        raise ValueError("Query manifest does not match CSV file set")

    for filename, entry in lookup.items():
        if entry["csv_sha256"] != expected_files[filename]:
            raise ValueError(f"CSV hash mismatch: {filename}")

        query_hash = hashlib.sha256(
            canonical_json(entry["query"]).encode("utf-8")
        ).hexdigest()

        if query_hash != entry["query_sha256"]:
            raise ValueError(f"Query hash mismatch: {filename}")

        if query_hash != Path(filename).stem:
            raise ValueError(f"Filename/query mismatch: {filename}")

    version = "google-trends-query-verified-v1"
    metadata_hash = hashlib.sha256(metadata_bytes).hexdigest()
    identity = canonical_json({
        "adapter_version": version,
        "csv_input_sha256": batch.input_sha256,
        "query_manifest_sha256": metadata_hash,
    }).encode("utf-8")

    new_batch_id = batch_id_for(identity, "google_trends", version)
    new_rows = []

    for row in batch.rows:
        entry = lookup[row.source_file]
        query = entry["query"]
        payload = json.loads(row.payload_json)
        source = payload["source_csv_row"]

        for field in (
            "geo_id", "geo_name", "keyword", "search_geo",
            "category", "timezone_minutes",
        ):
            if source[field] != str(query[field]):
                raise ValueError(f"Query/CSV field mismatch: {field}")

        if source["collected_at"] != entry["collected_at"]:
            raise ValueError("Collection timestamp mismatch")

        period = date.fromisoformat(source["date"])
        if not (
            date.fromisoformat(query["start"])
            <= period
            <= date.fromisoformat(query["end"])
        ):
            raise ValueError("CSV period outside requested timeframe")

        quality = [
            "SINGLE_KEYWORD_NORMALIZATION",
            "SOURCE_PARTIAL_FLAG_NOT_PRESERVED",
        ]
        if payload["period_open_at_collection"]:
            quality.append("PERIOD_OPEN_AT_COLLECTION")

        payload.update({
            "adapter_version": version,
            "query": query,
            "query_sha256": entry["query_sha256"],
            "query_manifest_sha256": metadata_hash,
            "query_manifest": metadata if not new_rows else None,
            "request_timeframe": f"{query['start']} {query['end']}",
            "search_property": query["property"],
            "normalization_group": entry["query_sha256"],
            "normalization_scope": "single_keyword_full_requested_window",
            "query_provenance": metadata["query_provenance"],
            "quality_codes": quality,
        })

        new_rows.append(replace(
            row,
            batch_id=new_batch_id,
            payload_json=canonical_json(payload),
            payload_hash=payload_hash(payload),
        ))

    return replace(
        batch,
        batch_id=new_batch_id,
        input_sha256=hashlib.sha256(identity).hexdigest(),
        rows=tuple(new_rows),
    )
