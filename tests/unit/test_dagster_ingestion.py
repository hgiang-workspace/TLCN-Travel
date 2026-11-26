"""Manual Bronze import wrapper; unit fixtures never target production storage."""

import csv
import hashlib
import json
import re
from pathlib import Path
from unittest.mock import Mock

import pytest

dg = pytest.importorskip("dagster")
from orchestration.dagster import jobs  # noqa: E402
from travel_intelligence.ingestion import bronze_writer, google_trends  # noqa: E402

CONFIG = {
    "source": "tripadvisor",
    "snapshot": "input.json",
    "ingest_date": "2026-01-01",
    "execute_writes": False,
}
FIXTURE = Path(__file__).resolve().parents[1] / "fixtures/tripadvisor_minimal.json"


def input_root(monkeypatch, tmp_path):

    original = jobs.Path
    root = tmp_path / "inputs"
    root.mkdir()
    root.joinpath("input.json").write_text(
        json.dumps(
            [
                {
                    "record_id": "fixture",
                    "source_url": "https://example.test/place",
                    "reviews": [{"text": "test fixture"}],
                }
            ]
        )
    )
    monkeypatch.setattr(
        jobs, "Path", lambda v: root if v == "/opt/dagster/inputs" else original(v)
    )
    return root


def test_default_config_is_nonwriting():
    result = dg.validate_run_config(
        jobs.import_bronze,
        {
            "ops": {
                "bronze_importing": {
                    "config": {k: v for k, v in CONFIG.items() if k != "execute_writes"}
                }
            }
        },
    )
    assert result["ops"]["bronze_importing"]["config"]["execute_writes"] is False
    assert jobs.bronze_importing.retry_policy.max_retries == 0


def test_dry_run_uses_adapter_without_object_store(monkeypatch, tmp_path):
    import minio

    root = input_root(monkeypatch, tmp_path)
    constructor = Mock(side_effect=AssertionError("DRY_RUN must not connect to MinIO"))
    monkeypatch.setattr(minio, "Minio", constructor)
    with dg.build_op_context(config=CONFIG) as context:
        result = jobs.bronze_importing(context)
        assert result["state"] == "DRY_RUN" and result["accepted_records"] == 1
        assert not list(context.get_events())
    assert root.joinpath("input.json").exists()
    constructor.assert_not_called()


@pytest.mark.parametrize(
    "override",
    [
        {"snapshot": "../outside.json"},
        {"snapshot": "/etc/passwd"},
        {"snapshot": "missing.json"},
        {"ingest_date": "bad"},
    ],
)
def test_invalid_inputs_fail_before_storage(monkeypatch, tmp_path, override):
    import minio

    input_root(monkeypatch, tmp_path)
    constructor = Mock()
    monkeypatch.setattr(minio, "Minio", constructor)
    with dg.build_op_context(config={**CONFIG, **override}) as context:
        with pytest.raises(dg.Failure):
            jobs.bronze_importing(context)
    constructor.assert_not_called()


def test_symlink_outside_mount_rejected(monkeypatch, tmp_path):
    root = input_root(monkeypatch, tmp_path)
    outside = tmp_path / "outside.json"
    outside.write_text("[]")
    root.joinpath("link.json").symlink_to(outside)
    with dg.build_op_context(config={**CONFIG, "snapshot": "link.json"}) as context:
        with pytest.raises(dg.Failure, match="input mount"):
            jobs.bronze_importing(context)


def trends_snapshots():
    for geo_id, name, interest in (("ha-noi", "Hà Nội", 42), ("da-nang", "Đà Nẵng", 78)):
        yield {
            "query": {
                "geo_id": f"vn-travel-geo:{geo_id}",
                "geo_name": name,
                "keyword": f"du lịch {name}",
                "search_geo": "VN",
                "start": "2026-01-01",
                "end": "2026-01-31",
                "category": 0,
                "property": "",
                "timezone_minutes": 420,
                "client": "pytrends",
                "language": "vi-VN",
            },
            "response": {
                "default": {"timelineData": [{"time": "1767225600", "value": [interest]}]}
            },
            "collected_at": "2026-02-01T00:00:00+00:00",
        }


@pytest.mark.parametrize(
    ("bad_input", "message"),
    [
        ("missing", "input mount"),
        ("query", "missing query metadata"),
        ("empty", "No timeline data"),
        ("duplicate", "Invalid/duplicate Google Trends timeline point"),
        ("score", "Invalid/duplicate Google Trends timeline point"),
    ],
)
def test_google_trends_invalid_write_input_stops_before_storage(
    monkeypatch, tmp_path, bad_input, message
):
    import minio

    root = input_root(monkeypatch, tmp_path)
    snapshot = next(trends_snapshots())
    query = snapshot["query"]
    point = snapshot["response"]["default"]["timelineData"][0]
    if bad_input == "query":
        del query["start"]
    timeline = {
        "empty": [],
        "duplicate": [point, point],
        "score": [{**point, "value": [101]}],
    }.get(bad_input, [point])
    if bad_input != "missing":
        snapshot["response"]["default"]["timelineData"] = timeline
        root.joinpath("trends.json").write_text(
            json.dumps(snapshot),
            encoding="utf-8",
        )
    constructor = Mock()
    monkeypatch.setattr(minio, "Minio", constructor)
    config = {
        **CONFIG,
        "source": "google_trends",
        "snapshot": "trends.json",
        "execute_writes": True,
    }
    with dg.build_op_context(config=config) as context:
        with pytest.raises(dg.Failure, match=re.escape(message)):
            jobs.bronze_importing(context)
    constructor.assert_not_called()


def test_google_trends_combined_csv_export_from_cache(monkeypatch, tmp_path):
    import sys

    snapshots = list(trends_snapshots())
    provinces = tmp_path / "provinces.yaml"
    provinces.write_text(
        json.dumps(
            [
                {key: snapshot["query"][key] for key in ("geo_id", "geo_name")}
                for snapshot in snapshots
            ]
        ),
        encoding="utf-8",
    )
    cache = tmp_path / "cache"
    cache_paths = []
    for snapshot in snapshots:
        query = google_trends.canonical_json(snapshot["query"]).encode()
        path = cache / "raw" / f"{hashlib.sha256(query).hexdigest()}.csv"
        google_trends.write_csv_snapshot(path, snapshot)
        cache_paths.append(path)
    target = tmp_path / "combined.csv"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "google_trends",
            "--provinces", str(provinces),
            "--output", str(cache),
            "--start", "2026-01-01",
            "--end", "2026-01-31",
            "--cache-only",
            "--csv-output", str(target),
        ],
    )
    fetch = Mock(side_effect=AssertionError("cache-only export must not fetch"))
    monkeypatch.setattr(google_trends.PytrendsClient, "fetch", fetch)
    assert google_trends.main() == 0
    first = target.read_bytes()
    assert [batch.batch_id for batch in google_trends.prepare_combined_csv(target)] == [
        google_trends.prepare_batch(snapshot, target).batch_id for snapshot in snapshots
    ]
    cache_paths.pop().unlink()
    with pytest.raises(FileNotFoundError, match="Google Trends cache missing"):
        google_trends.main()
    assert target.read_bytes() == first
    fetch.assert_not_called()


def test_google_trends_combined_csv_validates_all_rows_before_writing(
    monkeypatch, tmp_path
):
    import minio

    root = input_root(monkeypatch, tmp_path)
    target = root / "trends.csv"
    snapshots = list(trends_snapshots())
    with target.open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=google_trends.COMBINED_CSV_FIELDS)
        writer.writeheader()
        writer.writerows(google_trends.csv_rows(snapshots[0], google_trends.QUERY_FIELDS))
        bad = next(google_trends.csv_rows(snapshots[1], google_trends.QUERY_FIELDS))
        writer.writerow({**bad, "interest": 101})
    constructor = Mock()
    monkeypatch.setattr(minio, "Minio", constructor)
    config = {
        **CONFIG,
        "source": "google_trends",
        "snapshot": target.name,
        "execute_writes": True,
    }
    with dg.build_op_context(config=config) as context:
        with pytest.raises(dg.Failure, match="Invalid/duplicate Google Trends timeline"):
            jobs.bronze_importing(context)
    constructor.assert_not_called()


def test_google_trends_combined_csv_retry_and_replay(monkeypatch, tmp_path):
    import minio

    root = input_root(monkeypatch, tmp_path)
    target = root / "trends.csv"
    snapshots = list(trends_snapshots())
    batch_ids = [
        google_trends.prepare_batch(snapshot, target).batch_id for snapshot in snapshots
    ]
    google_trends.write_combined_csv(target, snapshots, batch_ids)
    bucket_root = tmp_path / "bucket"
    store = bronze_writer.LocalObjectStore(bucket_root)
    client = Mock()
    client.bucket_exists.return_value = True
    monkeypatch.setattr(minio, "Minio", Mock(return_value=client))
    for name in ("MINIO_ENDPOINT", "MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD"):
        monkeypatch.setenv(name, "fixture")
    monkeypatch.setattr(bronze_writer, "MinioObjectStore", lambda *_: store)
    publish = bronze_writer.publish_bronze

    def interrupt_second(object_store, batch, **kwargs):
        return publish(
            object_store,
            batch,
            fail_after_staging=batch.batch_id == batch_ids[1],
            **kwargs,
        )

    config = {
        **CONFIG,
        "source": "google_trends",
        "snapshot": target.name,
        "execute_writes": True,
    }
    monkeypatch.setattr(bronze_writer, "publish_bronze", interrupt_second)
    with dg.build_op_context(config=config) as context:
        with pytest.raises(dg.Failure, match="Bronze publication failed"):
            jobs.bronze_importing(context)
    assert [
        path.stem for path in bucket_root.glob("bronze/_manifests/google_trends/*.json")
    ] == batch_ids[:1]

    monkeypatch.setattr(bronze_writer, "publish_bronze", publish)
    with dg.build_op_context(config=config) as context:
        resumed = jobs.bronze_importing(context)
    assert (resumed["published_batches"], resumed["skipped_batches"]) == (1, 1)
    assert resumed["rows_updated"] == 1
    assert [batch["batch_id"] for batch in resumed["batches"]] == batch_ids
    assert [batch["operation"] for batch in resumed["batches"]] == [
        "already_published",
        "published",
    ]
    with dg.build_op_context(config=config) as context:
        replay = jobs.bronze_importing(context)
    assert replay["operation"] == "already_published"
    assert replay["rows_updated"] == 0
    assert [batch["object_pins"] for batch in replay["batches"]] == [
        batch["object_pins"] for batch in resumed["batches"]
    ]
