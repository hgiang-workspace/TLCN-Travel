"""Synthetic Bronze v2 verification against an existing MinIO instance."""

from __future__ import annotations

import json
import os
from datetime import date, datetime, timedelta, timezone
from io import BytesIO
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from minio import Minio

from travel_intelligence.ingestion.adapters import (
    adapt_foody,
    adapt_tiktok,
    adapt_tripadvisor,
    adapt_vexere,
    batch_id_for,
)
from travel_intelligence.ingestion.bronze_read import (
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_writer import (
    BRONZE_SCHEMA,
    MinioObjectStore,
    publish_bronze,
)

FIXTURE_ROOT = Path(__file__).parents[1] / "fixtures"
CASES = (
    ("tripadvisor", "tripadvisor_minimal.json", adapt_tripadvisor, 1, 2, "reviews"),
    ("foody", "foody_minimal.json", adapt_foody, 1, 0, None),
    ("tiktok", "tiktok_minimal.json", adapt_tiktok, 1, 2, "comments"),
    ("vexere", "vexere_minimal.json", adapt_vexere, 1, 0, None),
)


@pytest.fixture(scope="module")
def minio_context():
    names = ("MINIO_ENDPOINT", "MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD", "S3_BUCKET")
    values = {name: os.environ.get(name, "") for name in names}
    missing = [name for name, value in values.items() if not value]
    if missing:
        pytest.skip("MinIO unavailable; missing " + ", ".join(missing))
    endpoint = values["MINIO_ENDPOINT"]
    secure = endpoint.startswith("https://")
    endpoint = endpoint.removeprefix("http://").removeprefix("https://")
    client = Minio(
        endpoint,
        access_key=values["MINIO_ROOT_USER"],
        secret_key=values["MINIO_ROOT_PASSWORD"],
        secure=secure,
    )
    try:
        if not client.bucket_exists(values["S3_BUCKET"]):
            pytest.skip("MinIO unavailable; configured bucket does not exist")
    except Exception as exc:
        pytest.skip(f"MinIO unavailable: {type(exc).__name__}")
    return client, values["S3_BUCKET"]


def _get(client, bucket, key):
    response = client.get_object(bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def _final_objects(client, bucket, source):
    return {
        item.object_name
        for item in client.list_objects(
            bucket, prefix=f"bronze/{source}/", recursive=True
        )
        if "/_staging/" not in item.object_name
        and not item.object_name.endswith(".json")
    }


def _verify_final(client, bucket, publication, adapter_result, expected_nested, field):
    manifest = json.loads(_get(client, bucket, publication.manifest_key))
    table = pq.read_table(BytesIO(_get(client, bucket, publication.parquet_key)))
    rows = table.to_pylist()
    assert table.schema == BRONZE_SCHEMA
    assert len(table.schema) == 11
    assert table.schema.field("source_row_index").type == pa.int64()
    assert all(row["source_row_index"] is not None for row in rows)
    assert manifest["status"] == "success"
    assert manifest["contract_version"] == "bronze-contract-v2"
    assert manifest["schema_version"] == "bronze-v2"
    assert "source_row_index" in manifest["schema"]
    assert manifest["parquet_key"] == publication.parquet_key
    assert manifest["row_count"] == len(rows) == adapter_result.accepted_records
    assert manifest["nested_review_count"] == expected_nested
    actual_nested = (
        sum(len(json.loads(row["payload_json"])[field]) for row in rows) if field else 0
    )
    assert actual_nested == manifest["nested_review_count"]
    assert manifest["payload_hashes"] == [row["payload_hash"] for row in rows]
    assert [row["source_row_index"] for row in rows] == [
        row.source_row_index for row in adapter_result.rows
    ]
    assert [row["payload_json"] for row in rows] == [
        row.payload_json for row in adapter_result.rows
    ]


@pytest.mark.parametrize(
    ("source", "filename", "adapter", "expected_rows", "expected_nested", "field"),
    CASES,
)
def test_bronze_v2_minio_publish_and_idempotency(
    minio_context, source, filename, adapter, expected_rows, expected_nested, field
):
    client, bucket = minio_context
    adapter_result = adapter(FIXTURE_ROOT / filename)
    before = _final_objects(client, bucket, source)
    first = publish_bronze(MinioObjectStore(client, bucket), adapter_result)
    assert first.status in {"published", "already_published"}
    assert first.row_count == expected_rows
    _verify_final(client, bucket, first, adapter_result, expected_nested, field)
    second = publish_bronze(MinioObjectStore(client, bucket), adapter_result)
    assert second.status == "already_published"
    assert second.batch_id == first.batch_id
    assert second.parquet_key == first.parquet_key
    assert _final_objects(client, bucket, source) == before | {first.parquet_key}


def test_bronze_v2_identity_and_recovery(minio_context, tmp_path):
    client, bucket = minio_context
    record = json.loads((FIXTURE_ROOT / "tripadvisor_minimal.json").read_text())[0]
    duplicate_path = tmp_path / "duplicate.json"
    duplicate_path.write_text(json.dumps([record, record]), encoding="utf-8")
    duplicate = adapt_tripadvisor(duplicate_path)
    assert [row.source_row_index for row in duplicate.rows] == [0, 1]
    assert duplicate.rows[0].payload_hash == duplicate.rows[1].payload_hash
    assert duplicate.rows[0].source_row_index != duplicate.rows[1].source_row_index

    gap_path = tmp_path / "gap.json"
    gap_path.write_text(
        json.dumps([{"record_id": "invalid", "source_url": "x"}, record]),
        encoding="utf-8",
    )
    gap = adapt_tripadvisor(gap_path)
    assert gap.rejected_records == 1
    assert [row.source_row_index for row in gap.rows] == [1]

    v1_batch = batch_id_for(
        duplicate_path.read_bytes(),
        "tripadvisor",
        "tripadvisor-adapter-v1",
        contract_version="bronze-contract-v1",
    )
    assert v1_batch != duplicate.batch_id

    recovery_record = dict(record)
    recovery_record["record_id"] = f"synthetic-recovery-v2-{uuid4().hex}"
    recovery_path = tmp_path / "recovery.json"
    recovery_path.write_text(json.dumps([recovery_record]), encoding="utf-8")
    started = datetime.now(timezone.utc)
    recovery = adapt_tripadvisor(recovery_path, ingested_at=started)
    store = MinioObjectStore(client, bucket)
    ingest_date = date.today()
    with pytest.raises(RuntimeError, match="simulated failure"):
        publish_bronze(
            store, recovery, ingest_date=ingest_date, fail_after_staging=True
        )
    staging = (
        f"bronze/tripadvisor/place/ingest_date={ingest_date.isoformat()}"
        f"/batch_id={recovery.batch_id}/_staging/part-00000.parquet"
    )
    assert store.get(staging) is not None
    staged_bytes = store.get(staging)
    rebuilt = adapt_tripadvisor(recovery_path, ingested_at=started + timedelta(days=1))
    retry = publish_bronze(store, rebuilt, ingest_date=ingest_date)
    assert store.get(retry.parquet_key) == staged_bytes
    assert retry.status == "published"
    assert publish_bronze(store, recovery, ingest_date=ingest_date).status == (
        "already_published"
    )


def test_real_minio_conditional_creation_prevents_overwrite(minio_context):
    client, bucket = minio_context
    store = MinioObjectStore(client, bucket)
    key = f"bronze/_integration/immutable-{uuid4().hex}.bin"
    store.put(key, b"first", "application/octet-stream")
    # A request bypassing the initial GET proves server-side If-None-Match,
    # independently from the client's own collision precheck.
    response = store.http.request(
        "PUT",
        client.get_presigned_url("PUT", bucket, key),
        body=b"conflict",
        headers={"If-None-Match": "*"},
        retries=False,
    )
    try:
        assert response.status == 412
    finally:
        response.release_conn()
    assert store.get(key) == b"first"
    with pytest.raises(FileExistsError):
        store.put(key, b"conflict", "application/octet-stream")
    assert store.get(key) == b"first"


def test_bronze_v2_minio_sharded_publish_and_read(minio_context, tmp_path):
    client, bucket = minio_context
    base_record = json.loads(
        (FIXTURE_ROOT / "tripadvisor_minimal.json").read_text()
    )[0]
    records = [
        {**base_record, "record_id": f"synthetic-shard-{uuid4().hex}-{index}"}
        for index in range(5)
    ]
    snapshot = tmp_path / "sharded.json"
    snapshot.write_text(json.dumps(records), encoding="utf-8")
    adapter_result = adapt_tripadvisor(snapshot)
    store = MinioObjectStore(client, bucket)
    publication = publish_bronze(store, adapter_result, shard_size=2)

    assert publication.status == "published"
    assert publication.parquet_keys == tuple(
        publication.parquet_key.replace("part-00000", f"part-{index:05d}")
        for index in range(3)
    )
    manifest = json.loads(store.get(publication.manifest_key))
    assert manifest["parquet_key"] == publication.parquet_keys[0]
    assert manifest["parquet_keys"] == list(publication.parquet_keys)
    assert manifest["shard_row_limit"] == 2
    assert [shard["row_count"] for shard in manifest["shards"]] == [2, 2, 1]
    assert manifest["row_count"] == 5
    assert manifest["payload_hashes"] == [
        row.payload_hash for row in adapter_result.rows
    ]
    assert manifest["staging_keys"] == [
        key.replace("/part-", "/_staging/part-")
        for key in publication.parquet_keys
    ]

    for key, shard in zip(
        publication.parquet_keys, manifest["shards"], strict=True
    ):
        assert store.get(key) is not None
        table = pq.read_table(BytesIO(store.get(key)))
        assert table.schema == BRONZE_SCHEMA
        assert table.num_rows == shard["row_count"]
        assert [row["payload_hash"] for row in table.to_pylist()] == shard[
            "payload_hashes"
        ]
    assert {*publication.parquet_keys} <= _final_objects(
        client, bucket, "tripadvisor"
    )

    pins = pin_bronze_objects(store, [publication.manifest_key])
    reader = BronzeSnapshotReader(store)
    rows = list(reader.records(pins))
    assert [row["source_row_index"] for row in rows] == [0, 1, 2, 3, 4]
    assert {row["bronze_object_uri"] for row in rows} == {
        f"s3://{key}" for key in publication.parquet_keys
    }
    assert len(reader.verify(pins)) == 1 + len(publication.parquet_keys)

    rerun = publish_bronze(store, adapter_result, shard_size=99)
    assert rerun.status == "already_published"
    assert rerun.parquet_keys == publication.parquet_keys
    assert rerun.parquet_key == publication.parquet_key
