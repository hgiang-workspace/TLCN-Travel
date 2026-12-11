import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pytest

from travel_intelligence.ingestion.adapters import (
    CONTRACT_VERSION,
    adapt_tripadvisor,
    batch_id_for,
)
from travel_intelligence.ingestion.bronze_writer import BRONZE_SCHEMA, publish_bronze
from travel_intelligence.ingestion.google_trends import prepare_batch


class MemoryStore:
    def __init__(self):
        self.objects = {}

    def get(self, key):
        return self.objects.get(key)

    def put(self, key, data, content_type):
        if key in self.objects and self.objects[key] != data:
            raise AssertionError("immutable object changed")
        self.objects[key] = data


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures/tripadvisor_minimal.json"


def test_publish_readback_and_idempotent_rerun():
    result = adapt_tripadvisor(FIXTURE)
    store = MemoryStore()
    first = publish_bronze(store, result, ingest_date=date(2026, 10, 17))
    count = len(store.objects)
    second = publish_bronze(store, result, ingest_date=date(2026, 10, 17))
    assert first.status == "published"
    assert first.parquet_key.startswith("bronze/tripadvisor/place/ingest_date=")
    assert second.status == "already_published"
    assert len(store.objects) == count
    assert first.row_count == 1
    assert first.nested_review_count == 2
    assert json.loads(store.objects[first.manifest_key])["status"] == "success"


def test_google_trends_layout_and_staging_retry():
    snapshot = {
        "query": {
            "geo_id": "vn-travel-geo:ha-noi",
            "geo_name": "Hà Nội",
            "keyword": "du lịch Hà Nội",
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
            "default": {
                "timelineData": [
                    {"time": "1767225600", "value": [42]},
                    {"time": "1767312000", "value": [50]},
                ]
            }
        },
        "collected_at": "2026-02-01T00:00:00+00:00",
    }
    day = date(2026, 2, 1)
    result = prepare_batch(snapshot, Path("trends.json"))
    store = MemoryStore()
    with pytest.raises(RuntimeError, match="simulated failure after staging"):
        publish_bronze(
            store, result, ingest_date=day, shard_size=1, fail_after_staging=True
        )
    root = f"bronze/google_trends/ingest_date={day}/batch_id={result.batch_id}"
    assert set(store.objects) == {
        f"{root}/_staging/part-00000.parquet",
        f"{root}/_staging/part-00001.parquet",
    }
    first = publish_bronze(store, result, ingest_date=day, shard_size=1)
    assert first.parquet_keys == (
        f"{root}/part-00000.parquet",
        f"{root}/part-00001.parquet",
    )
    assert first.row_count == 2
    assert first.manifest_key == f"bronze/_manifests/google_trends/{result.batch_id}.json"
    manifest = json.loads(store.objects[first.manifest_key])
    assert manifest["record_type"] == "interest_over_time"
    assert manifest["parquet_keys"] == list(first.parquet_keys)
    replay = prepare_batch(
        {**snapshot, "collected_at": "2026-02-02T00:00:00+00:00"}, Path("other.json")
    )
    assert replay.batch_id == result.batch_id
    before = dict(store.objects)
    assert publish_bronze(store, replay).status == "already_published"
    assert store.objects == before

    legacy = MemoryStore()
    prefix = "bronze/google_trends/"
    legacy_prefix = f"{prefix}interest_over_time/"
    for key, data in before.items():
        if key != first.manifest_key:
            legacy.objects[key.replace(prefix, legacy_prefix, 1)] = data
    legacy.objects[first.manifest_key] = before[first.manifest_key].replace(
        prefix.encode(), legacy_prefix.encode()
    )
    legacy_before = dict(legacy.objects)
    previous = publish_bronze(legacy, replay)
    assert previous.status == "already_published"
    assert "/interest_over_time/" in previous.parquet_key
    assert legacy.objects == legacy_before


def test_failure_leaves_staging_and_retry_publishes():
    result = adapt_tripadvisor(FIXTURE)
    store = MemoryStore()
    try:
        publish_bronze(
            store,
            result,
            ingest_date=date(2026, 10, 17),
            fail_after_staging=True,
        )
    except RuntimeError:
        pass
    assert any("_staging" in key for key in store.objects)
    assert not any("_manifests" in key for key in store.objects)
    retry = publish_bronze(store, result, ingest_date=date(2026, 10, 17))
    assert retry.status == "published"


def test_changed_input_has_different_batch(tmp_path):
    changed = tmp_path / "changed.json"
    changed.write_text(FIXTURE.read_text().replace("ta-1", "ta-2"), encoding="utf-8")
    assert adapt_tripadvisor(changed).batch_id != adapt_tripadvisor(FIXTURE).batch_id


def test_v2_schema_manifest_and_v1_batch_identity_separation():
    result = adapt_tripadvisor(FIXTURE)
    store = MemoryStore()
    publication = publish_bronze(store, result, ingest_date=date(2026, 10, 17))
    manifest = json.loads(store.objects[publication.manifest_key])
    v1_batch = batch_id_for(
        FIXTURE.read_bytes(),
        "tripadvisor",
        "tripadvisor-adapter-v1",
        contract_version="bronze-contract-v1",
    )
    assert CONTRACT_VERSION == "bronze-contract-v2"
    assert result.batch_id != v1_batch
    assert len(BRONZE_SCHEMA) == 11
    assert BRONZE_SCHEMA.field("source_row_index").type == pa.int64()
    assert manifest["contract_version"] == "bronze-contract-v2"
    assert manifest["schema_version"] == "bronze-v2"


def test_missing_published_parquet_is_not_reported_as_success():
    import pytest

    result = adapt_tripadvisor(FIXTURE)
    store = MemoryStore()
    published = publish_bronze(store, result)
    del store.objects[published.parquet_key]
    with pytest.raises(ValueError, match="Parquet is missing"):
        publish_bronze(store, result)


def test_corrupt_published_payload_is_not_skipped():
    import pytest

    result = adapt_tripadvisor(FIXTURE)
    store = MemoryStore()
    published = publish_bronze(store, result)
    store.objects[published.parquet_key] = b"corrupt"
    with pytest.raises(Exception):
        publish_bronze(store, result)


def test_fresh_process_resume_retains_original_timestamp_and_bytes():
    from datetime import datetime, timezone

    import pytest

    first = adapt_tripadvisor(
        FIXTURE, ingested_at=datetime(2026, 1, 1, tzinfo=timezone.utc)
    )
    second = adapt_tripadvisor(
        FIXTURE, ingested_at=datetime(2026, 1, 2, tzinfo=timezone.utc)
    )
    assert first.batch_id == second.batch_id
    store = MemoryStore()
    day = date(2026, 1, 1)
    with pytest.raises(RuntimeError):
        publish_bronze(store, first, ingest_date=day, fail_after_staging=True)
    staged = next(v for k, v in store.objects.items() if "/_staging/" in k)
    published = publish_bronze(store, second, ingest_date=day)
    assert store.objects[published.parquet_key] == staged
    assert (
        publish_bronze(store, second, ingest_date=date(2026, 1, 3)).status
        == "already_published"
    )


def test_manifest_identity_mismatch_fails_without_any_writes():
    import pytest

    result = adapt_tripadvisor(FIXTURE)
    store = MemoryStore()
    published = publish_bronze(store, result)
    manifest = json.loads(store.objects[published.manifest_key])
    manifest["input_sha256"] = "foreign"
    store.objects[published.manifest_key] = json.dumps(manifest).encode()
    before = dict(store.objects)
    with pytest.raises(ValueError, match="identity"):
        publish_bronze(store, result)
    assert before == store.objects


def test_final_readback_failure_never_publishes_manifest():
    import pytest

    class CorruptingStore(MemoryStore):
        def put(self, key, data, content_type):
            super().put(
                key,
                b"corrupt"
                if key.endswith(".parquet") and "/_staging/" not in key
                else data,
                content_type,
            )

    store = CorruptingStore()
    with pytest.raises(ValueError, match="readback"):
        publish_bronze(store, adapt_tripadvisor(FIXTURE))
    assert not any("/_manifests/" in key for key in store.objects)


def test_missing_or_conflicting_staging_is_never_overwritten():
    import pytest

    store = MemoryStore()
    result = adapt_tripadvisor(FIXTURE)
    with pytest.raises(RuntimeError):
        publish_bronze(store, result, fail_after_staging=True)
    key = next(iter(store.objects))
    store.objects[key] = b"foreign"
    before = dict(store.objects)
    with pytest.raises(Exception):
        publish_bronze(store, result)
    assert before == store.objects


def test_minio_object_store_put_checks_immutable_collision():
    from unittest.mock import Mock

    import pytest

    from travel_intelligence.ingestion.bronze_writer import MinioObjectStore

    client = Mock()
    response = Mock()
    response.read.return_value = b"first"
    client.get_object.return_value = response
    store = MinioObjectStore(client, "fixture")
    store.put("key", b"first", "text/plain")
    client.put_object.assert_not_called()
    with pytest.raises(FileExistsError):
        store.put("key", b"second", "text/plain")
    client.put_object.assert_not_called()


def test_minio_atomic_create_collision_and_no_retry(monkeypatch):
    from unittest.mock import Mock

    import pytest

    from travel_intelligence.ingestion.bronze_writer import MinioObjectStore

    client = Mock()
    client.get_presigned_url.return_value = "http://fixture/key?signed=secret"
    store = MinioObjectStore(client, "fixture")
    store.http = Mock()
    response = Mock(status=412)
    store.http.request.return_value = response
    monkeypatch.setattr(store, "get", Mock(side_effect=[None, b"foreign"]))
    with pytest.raises(FileExistsError):
        store.put("key", b"new", "application/octet-stream")
    store.http.request.assert_called_once()
    assert store.http.request.call_args.kwargs["headers"]["If-None-Match"] == "*"
    assert store.http.request.call_args.kwargs["retries"] is False
    response.release_conn.assert_called_once()


def test_ambiguous_put_error_does_not_expose_signed_url(monkeypatch):
    from unittest.mock import Mock

    import pytest

    from travel_intelligence.ingestion.bronze_writer import MinioObjectStore

    client = Mock()
    client.get_presigned_url.return_value = "http://fixture?secret=credential"
    store = MinioObjectStore(client, "fixture")
    store.http = Mock()
    store.http.request.side_effect = OSError("http://fixture?secret=credential")
    monkeypatch.setattr(store, "get", lambda _: None)
    with pytest.raises(RuntimeError, match="outcome is unknown") as err:
        store.put("key", b"bytes", "application/octet-stream")
    assert "credential" not in str(err.value)
    store.http.request.assert_called_once()
