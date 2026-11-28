"""Preserve daily weather CSV values in source-aligned, in-memory Bronze rows."""

from __future__ import annotations

import calendar
import csv
import hashlib
import io
import json
import math
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

from .tripadvisor import BronzeRow, batch_id_for, canonical_json, payload_hash

VERSION = "open-meteo-daily-csv-v1"
SOURCE_ID = "open_meteo"
RECORD_TYPE = "daily_weather_csv_v1"
FIELDS = (
    "date", "province", "latitude", "longitude", "temperature_2m_max",
    "temperature_2m_min", "temperature_2m_mean", "rain_sum",
)
NUMERIC_FIELDS = FIELDS[2:]


def inspect_weather(input_dir: Path) -> dict:
    """Report structural/data issues without assigning units or geography IDs."""
    files = sorted(input_dir.glob("*.csv"))
    if not files:
        raise ValueError(f"No weather CSV files found in {input_dir}")

    issues = Counter()
    examples = []
    profiles = []
    all_dates = set()
    natural_keys = set()
    labels = set()
    complete_months = 0
    incomplete_months = 0
    incomplete_examples = []
    total_rows = 0

    def issue(code: str, file: str, line: int | None) -> None:
        issues[code] += 1
        if len(examples) < 10:
            examples.append({"code": code, "file": file, "line": line})

    for path in files:
        raw = path.read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
        if reader.fieldnames is None or sorted(reader.fieldnames) != sorted(FIELDS):
            raise ValueError(f"Unexpected weather header: {path.name}")
        dates = set()
        file_labels = set()
        coordinates = set()
        months = defaultdict(set)
        row_count = 0

        for line, row in enumerate(reader, start=2):
            row_count += 1
            total_rows += 1
            if None in row or any(value is None for value in row.values()):
                issue("COLUMN_COUNT_MISMATCH", path.name, line)
                continue
            label = row["province"].strip()
            if label:
                file_labels.add(label)
                labels.add(label)
            else:
                issue("MISSING_LOCATION_LABEL", path.name, line)
            try:
                day = date.fromisoformat(row["date"])
                if day.isoformat() != row["date"]:
                    raise ValueError("Expected YYYY-MM-DD")
            except ValueError:
                issue("INVALID_DATE", path.name, line)
                day = None
            if day is not None:
                if day in dates:
                    issue("DUPLICATE_DATE_IN_FILE", path.name, line)
                dates.add(day)
                all_dates.add(day)
                months[(day.year, day.month)].add(day)

            values = {}
            for field in NUMERIC_FIELDS:
                try:
                    number = float(row[field])
                    if not math.isfinite(number):
                        raise ValueError("Nonfinite number")
                    values[field] = number
                except ValueError:
                    issue(f"MISSING_OR_INVALID_{field.upper()}", path.name, line)
            lat, lon = values.get("latitude"), values.get("longitude")
            if lat is not None and not -90 <= lat <= 90:
                issue("INVALID_LATITUDE", path.name, line)
            if lon is not None and not -180 <= lon <= 180:
                issue("INVALID_LONGITUDE", path.name, line)
            if lat is not None and lon is not None:
                coordinates.add((lat, lon))
                if day is not None and label:
                    key = (label, lat, lon, day)
                    if key in natural_keys:
                        issue("DUPLICATE_LOCATION_DATE", path.name, line)
                    natural_keys.add(key)
            low = values.get("temperature_2m_min")
            mean = values.get("temperature_2m_mean")
            high = values.get("temperature_2m_max")
            if all(value is not None for value in (low, mean, high)):
                if not low <= mean <= high:
                    issue("INVALID_TEMPERATURE_ORDER", path.name, line)
            if values.get("rain_sum", 0) < 0:
                issue("NEGATIVE_RAIN", path.name, line)

        if row_count == 0:
            issue("EMPTY_FILE", path.name, None)
        if len(file_labels) != 1:
            issue("EXPECTED_ONE_LOCATION_LABEL_PER_FILE", path.name, None)
        if len(coordinates) != 1:
            issue("EXPECTED_ONE_COORDINATE_PAIR_PER_FILE", path.name, None)
        missing_days = ((max(dates) - min(dates)).days + 1 - len(dates)) if dates else 0
        if missing_days:
            issue("DATE_GAPS_IN_FILE", path.name, None)
        for (year, month), month_dates in sorted(months.items()):
            expected = calendar.monthrange(year, month)[1]
            if len(month_dates) == expected:
                complete_months += 1
            else:
                incomplete_months += 1
                if len(incomplete_examples) < 5:
                    incomplete_examples.append({
                        "file": path.name, "month": f"{year:04d}-{month:02d}",
                        "available_days": len(month_dates), "expected_days": expected,
                    })
        profiles.append({
            "file": path.name, "sha256": digest, "row_count": row_count,
            "location_labels": sorted(file_labels),
            "coordinates": [list(pair) for pair in sorted(coordinates)],
            "first_date": min(dates).isoformat() if dates else None,
            "last_date": max(dates).isoformat() if dates else None,
            "unique_dates": len(dates), "missing_days_in_range": missing_days,
        })

    input_digest = hashlib.sha256(json.dumps(
        [{"file": p["file"], "sha256": p["sha256"]} for p in profiles],
        ensure_ascii=True, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")).hexdigest()
    return {
        "mode": "PLAN", "writes_authorized": False,
        "declared_provider": "open_meteo", "provider_basis": "owner_statement",
        "input_sha256": input_digest, "file_count": len(files),
        "row_count": total_rows, "location_label_count": len(labels),
        "first_date": min(all_dates).isoformat() if all_dates else None,
        "last_date": max(all_dates).isoformat() if all_dates else None,
        "data_checks_passed": not issues, "issue_counts": dict(issues),
        "issue_examples": examples,
        "complete_file_months": complete_months,
        "incomplete_file_months": incomplete_months,
        "incomplete_month_examples": incomplete_examples,
        "temperature_unit": None, "rain_unit": None, "timezone": None,
        "request_context_verified": False, "geography_mapping_applied": False,
        "ready_for_dashboard": False,
        "note": (
            "CSV inventory only, not a Bronze publication plan. Provider defaults "
            "do not verify this export's units, timezone, endpoint, model or "
            "collection time. Coordinates are source points, not province means. "
            "Month completeness counts dates, not validated weather values."
        ),
        "input_files": profiles,
    }


@dataclass(frozen=True)
class WeatherBatch:
    batch_id: str
    input_sha256: str
    rows: tuple[BronzeRow, ...]
    files: tuple[dict, ...]
    inventory: dict
    source_id: str = SOURCE_ID
    record_type: str = RECORD_TYPE
    nested_field: None = None
    nested_review_count: int = 0
    rejected_records: int = 0

    @property
    def accepted_records(self) -> int:
        return len(self.rows)


def adapt_weather(directory: str | Path) -> WeatherBatch:
    """Use unchanged audited files; metadata absent from the export stays unknown."""
    directory = Path(directory)
    inventory = inspect_weather(directory)
    if not inventory["data_checks_passed"]:
        raise ValueError(f"Weather validation failed: {inventory['issue_counts']}")
    pins = tuple(
        {"file": entry["file"], "sha256": entry["sha256"]}
        for entry in inventory["input_files"]
    )
    manifest = {
        "adapter_version": VERSION, "source_id": SOURCE_ID,
        "record_type": RECORD_TYPE, "provider_basis": "owner_statement",
        "files": pins,
    }
    manifest_bytes = canonical_json(manifest).encode("utf-8")
    input_hash = hashlib.sha256(manifest_bytes).hexdigest()
    batch_id = batch_id_for(manifest_bytes, SOURCE_ID, VERSION)
    ingested = datetime.now(timezone.utc).isoformat()
    rows = []
    for pin in pins:
        path = directory / pin["file"]
        raw = path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != pin["sha256"]:
            raise ValueError(f"Weather file changed after validation: {path.name}")
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
        for row_number, record in enumerate(reader, start=2):
            payload = {
                "adapter_version": VERSION, "source_csv_row": record,
                "source_csv_sha256": pin["sha256"],
                "source_csv_row_number": row_number,
                "input_manifest_sha256": input_hash,
                "input_manifest": manifest if not rows else None,
                "provider_basis": "owner_statement",
                "request_context": {
                    "endpoint": None, "model": None, "timezone": None,
                    "temperature_unit": None, "rain_unit": None,
                    "collected_at": None,
                },
                "quality_codes": [
                    "SOURCE_REQUEST_CONTEXT_UNVERIFIED",
                    "SOURCE_UNITS_UNVERIFIED", "SOURCE_DATE_TIMEZONE_UNVERIFIED",
                    "SOURCE_COLLECTION_TIME_MISSING",
                ],
            }
            rows.append(BronzeRow(
                source_row_index=len(rows), source_id=SOURCE_ID,
                record_type=RECORD_TYPE,
                # Internal CSV locator, not a provider-issued observation ID.
                source_record_id=f"csv:{pin['sha256']}:{row_number}",
                source_uri=None, batch_id=batch_id, ingested_at=ingested,
                source_collected_at_raw=None, source_file=path.name,
                payload_hash=payload_hash(payload),
                payload_json=canonical_json(payload),
            ))
    if len(rows) != inventory["row_count"]:
        raise ValueError("Weather inventory/Bronze row count mismatch")
    if sorted(path.name for path in directory.glob("*.csv")) != [
        pin["file"] for pin in pins
    ]:
        raise ValueError("Weather CSV file set changed during adaptation")
    for pin in pins:
        raw = (directory / pin["file"]).read_bytes()
        if hashlib.sha256(raw).hexdigest() != pin["sha256"]:
            raise ValueError(f"Weather file changed during adaptation: {pin['file']}")
    return WeatherBatch(batch_id, input_hash, tuple(rows), pins, inventory)
