import csv
import hashlib
import json

import pytest

from travel_intelligence.ingestion.google_trends import (
    COLUMNS,
    adapt_google_trends,
    adapt_google_trends_verified,
)
from travel_intelligence.ingestion.tripadvisor import canonical_json


def write_csv(path, months=(1, 2), interest="40"):
    fields = sorted(COLUMNS)
    from datetime import datetime, timezone

    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for month in months:
            day = datetime(2026, month, 1, tzinfo=timezone.utc)
            writer.writerow(
                {
                    "geo_id": "test",
                    "geo_name": "Test",
                    "keyword": "travel Test",
                    "search_geo": "VN",
                    "category": "0",
                    "timezone_minutes": "420",
                    "collected_at": "2026-03-20T00:00:00Z",
                    "date": day.date().isoformat(),
                    "timestamp": str(int(day.timestamp())),
                    "interest": interest,
                }
            )


def test_preserves_raw_unknown_context_and_stable_identity(tmp_path):
    write_csv(tmp_path / "a.csv", months=(1, 2, 3))
    first = adapt_google_trends(tmp_path)
    second = adapt_google_trends(tmp_path)
    assert first.batch_id == second.batch_id
    assert [r.payload_hash for r in first.rows] == [r.payload_hash for r in second.rows]
    assert first.accepted_records == 3 and first.open_period_rows == 1
    payload = json.loads(first.rows[-1].payload_json)
    assert payload["source_csv_row"]["interest"] == "40"
    assert payload["normalization_group"] is None
    assert payload["request_timeframe"] is None
    assert payload["source_is_partial"] is None
    assert payload["period_open_at_collection"] is True
    assert first.rows[0].source_uri is None


@pytest.mark.parametrize("interest", ["101", "-1", "NaN", "", "40.5"])
def test_rejects_invalid_interest(tmp_path, interest):
    write_csv(tmp_path / "a.csv", interest=interest)
    with pytest.raises(ValueError):
        adapt_google_trends(tmp_path)


@pytest.mark.parametrize("months", [(1, 1), (1, 3)])
def test_rejects_duplicate_or_missing_month(tmp_path, months):
    write_csv(tmp_path / "a.csv", months=months)
    with pytest.raises(ValueError, match="Duplicate or missing month"):
        adapt_google_trends(tmp_path)


def test_rejects_duplicate_series_in_two_files(tmp_path):
    write_csv(tmp_path / "a.csv")
    write_csv(tmp_path / "b.csv")
    with pytest.raises(ValueError, match="Duplicate series"):
        adapt_google_trends(tmp_path)


def metadata_fixture(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    query = {
        "geo_id": "test", "geo_name": "Test", "keyword": "travel Test",
        "search_geo": "VN", "start": "2026-01-01", "end": "2026-03-20",
        "category": 0, "property": "", "timezone_minutes": 420,
        "client": "pytrends", "language": "vi-VN",
    }
    digest = hashlib.sha256(canonical_json(query).encode()).hexdigest()
    csv_path = raw / f"{digest}.csv"
    write_csv(csv_path)
    metadata = {
        "version": "google-trends-query-manifest-v1",
        "normalization_scope": "single_keyword_full_requested_window",
        "query_provenance": "reconstructed_from_crawler_and_filename_hash",
        "cross_keyword_comparison_allowed": False,
        "source_is_partial_preserved": False,
        "files": [{
            "file": csv_path.name,
            "csv_sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest(),
            "query_sha256": digest, "query": query,
            "collected_at": "2026-03-20T00:00:00Z",
        }],
    }
    path = tmp_path / "query_manifest.json"
    path.write_text(json.dumps(metadata), encoding="utf-8")
    return raw, path, metadata


def test_verified_metadata_changes_batch_and_preserves_query(tmp_path):
    raw, _, metadata = metadata_fixture(tmp_path)
    base = adapt_google_trends(raw)
    verified = adapt_google_trends_verified(raw)
    assert verified.batch_id != base.batch_id
    assert verified.accepted_records == base.accepted_records
    payload = json.loads(verified.rows[0].payload_json)
    assert payload["query"] == metadata["files"][0]["query"]
    assert payload["normalization_group"] == metadata["files"][0]["query_sha256"]
    assert payload["source_is_partial"] is None
    assert "REQUEST_CONTEXT_UNVERIFIED" not in payload["quality_codes"]
    assert verified.batch_id == adapt_google_trends_verified(raw).batch_id


def test_rejects_metadata_with_changed_query(tmp_path):
    raw, path, metadata = metadata_fixture(tmp_path)
    metadata["files"][0]["query"]["property"] = "youtube"
    path.write_text(json.dumps(metadata), encoding="utf-8")
    with pytest.raises(ValueError, match="Query hash mismatch"):
        adapt_google_trends_verified(raw)


def test_rejects_changed_csv_after_manifest(tmp_path):
    raw, _, _ = metadata_fixture(tmp_path)
    write_csv(next(raw.glob("*.csv")), interest="50")
    with pytest.raises(ValueError, match="CSV hash mismatch"):
        adapt_google_trends_verified(raw)
