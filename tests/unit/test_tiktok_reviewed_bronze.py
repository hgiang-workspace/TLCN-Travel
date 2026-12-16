import copy
import hashlib
import json
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from travel_intelligence.ingestion.bronze_writer import LocalObjectStore, publish_bronze
from travel_intelligence.ingestion.tiktok_geography import (
    bronze_geography,
    load_geography,
)
from travel_intelligence.ingestion.tiktok_reviewed import (
    adapt_reviewed_tiktok,
    adapt_reviewed_tiktok_snapshot,
)


def fixture_data():
    comment = {
        "source_comment_id": None,
        "author": "sample",
        "text": "Không tốt 30 phút",
    }
    first = {
        "platform": "tiktok",
        "video_id": "123",
        "observation_id": "o1",
        "observed_at": "2026-11-18T01:00:00+00:00",
        "like_count": 10,
        "comment_count": 3,
        "share_count": None,
        "view_count": None,
        "video_url": "https://www.tiktok.com/@sample/video/123",
        "description": "Fixture only",
        "comments": [comment],
    }
    latest = {
        **first,
        "observation_id": "o2",
        "like_count": 20,
        "observed_at": "2026-11-19T01:00:00+00:00",
    }
    raw = {
        "run": {"raw_format_version": "tiktok-observations-v1"},
        "observations": [first, latest],
        "associations": [
            {
                "video_id": "123",
                "observation_id": "o1",
                "keyword_id": "1",
                "keyword": "A",
                "province": "Target",
            },
            {
                "video_id": "123",
                "observation_id": "o2",
                "keyword_id": "2",
                "keyword": "B",
                "province": "Other target",
            },
        ],
        "errors": [],
    }
    video = {k: v for k, v in latest.items() if k != "comments"}
    video.update(
        total_engagement=None,
        relevance_status="uncertain",
        source_video_verified=False,
        review_basis="automated_description_screen",
        review_note="description-screen-v1; source not verified",
    )
    reviewed = {
        "metadata": {
            "format_version": "tiktok-cleaned-v1",
            "ready_for_publication": False,
            "review_scope": "description_only_not_video_verified",
        },
        "videos": [video],
        "associations": [],
        "comments": [
            {
                **comment,
                "platform": "tiktok",
                "video_id": "123",
                "comment_key": "local:sample",
                "observation_ids": ["o1", "o2"],
            }
        ],
    }
    for link in raw["associations"]:
        reviewed["associations"].append(
            {
                **{k: v for k, v in link.items() if k != "observation_id"},
                "platform": "tiktok",
                "observation_ids": [link["observation_id"]],
                "province_role": "search_target_not_verified_video_location",
            }
        )
    return raw, reviewed


def write_inputs(tmp_path, raw, reviewed):
    raw_path, reviewed_path = tmp_path / "raw.json", tmp_path / "reviewed.json"
    data = json.dumps(raw, ensure_ascii=False).encode()
    raw_path.write_bytes(data)
    reviewed = copy.deepcopy(reviewed)
    reviewed["metadata"]["source_sha256"] = hashlib.sha256(data).hexdigest()
    reviewed_path.write_text(json.dumps(reviewed, ensure_ascii=False), encoding="utf-8")
    return reviewed_path, raw_path


def test_preserves_raw_history_associations_nulls_reviews_and_comment_provenance(
    tmp_path,
):
    raw, reviewed = fixture_data()
    inputs = write_inputs(tmp_path, raw, reviewed)
    result = adapt_reviewed_tiktok(*inputs)
    assert result.accepted_records == 1
    assert result.raw_observation_count == 2
    assert result.association_count == 2
    assert result.nested_review_count == 1
    payload = json.loads(result.rows[0].payload_json)
    assert payload["observations"] == raw["observations"]
    assert payload["video"]["share_count"] is None
    assert payload["video"]["total_engagement"] is None
    assert payload["video"]["source_video_verified"] is False
    assert payload["comments"][0]["observation_ids"] == ["o1", "o2"]
    assert {x["province"] for x in payload["associations"]} == {
        "Target",
        "Other target",
    }


@pytest.mark.parametrize(
    "mutation",
    [
        "lost_link",
        "changed_province",
        "lost_comment",
        "changed_comment",
        "fake_verified",
        "wrong_measurement",
        "zero_imputed",
        "duplicate_video",
        "duplicate_comment",
    ],
)
def test_rejects_loss_fabrication_and_duplicates(tmp_path, mutation):
    raw, reviewed = fixture_data()
    if mutation == "lost_link":
        reviewed["associations"].pop()
    elif mutation == "changed_province":
        reviewed["associations"][0]["province"] = "Fabricated"
    elif mutation == "lost_comment":
        reviewed["comments"] = []
    elif mutation == "changed_comment":
        reviewed["comments"][0]["text"] = "Altered"
    elif mutation == "fake_verified":
        reviewed["videos"][0]["source_video_verified"] = True
    elif mutation == "wrong_measurement":
        reviewed["videos"][0]["like_count"] = 999
    elif mutation == "zero_imputed":
        reviewed["videos"][0]["total_engagement"] = 23
    elif mutation == "duplicate_video":
        reviewed["videos"].append(copy.deepcopy(reviewed["videos"][0]))
    elif mutation == "duplicate_comment":
        reviewed["comments"].append(copy.deepcopy(reviewed["comments"][0]))
    with pytest.raises(ValueError):
        adapt_reviewed_tiktok(*write_inputs(tmp_path, raw, reviewed))


def test_raw_hash_is_verified_before_adaptation(tmp_path):
    reviewed, raw = write_inputs(tmp_path, *fixture_data())
    raw.write_bytes(raw.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="hash"):
        adapt_reviewed_tiktok(reviewed, raw)


def test_parquet_manifest_counts_and_idempotent_republication(tmp_path):
    inputs = write_inputs(tmp_path, *fixture_data())
    result = adapt_reviewed_tiktok(
        *inputs, ingested_at=datetime(2026, 11, 22, tzinfo=timezone.utc)
    )
    store = LocalObjectStore(tmp_path / "objects")
    first = publish_bronze(store, result, ingest_date=date(2026, 11, 22))
    second_result = adapt_reviewed_tiktok(*inputs)
    assert second_result.batch_id == result.batch_id
    second = publish_bronze(store, second_result, ingest_date=date(2026, 11, 23))
    assert first.row_count == 1 and first.nested_review_count == 1
    assert second.status == "already_published"
    assert first.parquet_key == second.parquet_key
    table = pq.read_table(store.root / first.parquet_key)
    assert table.num_rows == 1
    assert table.to_pylist()[0]["record_type"] == "reviewed_video_v1"


def test_staging_failure_does_not_publish_success_manifest(tmp_path):
    result = adapt_reviewed_tiktok(*write_inputs(tmp_path, *fixture_data()))
    store = LocalObjectStore(tmp_path / "objects")
    with pytest.raises(RuntimeError, match="staging"):
        publish_bronze(store, result, fail_after_staging=True)
    assert not (store.root / "bronze/_manifests").exists()


def test_geography_alias_unknown_multi_scope_and_conflict():
    geography = load_geography()
    assert geography.resolve("Huế") == {
        "province_id": "thua-thien-hue",
        "destination_id": 57,
    }
    assert geography.resolve("Không biết") == dict.fromkeys(
        ("province_id", "destination_id")
    )
    links = [geography.enrich({"province": name}) for name in ("Đà Nẵng", "Lâm Đồng")]
    metadata = {"geography_mapping": geography.metadata}
    assert bronze_geography(links, metadata, geography) == {
        "province_id": None,
        "destination_id": None,
    }
    assert bronze_geography(links[:1], metadata, geography)["destination_id"] == 14
    links[0]["destination_id"] = 78
    with pytest.raises(ValueError, match="Conflicting"):
        bronze_geography(links, metadata, geography)


def test_geography_survives_clean_bronze_and_republication(tmp_path):
    geography = load_geography()
    raw, original_reviewed = fixture_data()
    for link in raw["associations"]:
        link["province"] = "Đà Nẵng"
        link.update(geography.resolve(link["province"]))
    raw["run"]["geography_mapping"] = geography.metadata
    raw_path, cleaned_path = tmp_path / "raw.json", tmp_path / "cleaned.json"
    reviewed_path = tmp_path / "reviewed.json"
    raw_path.write_text(json.dumps(raw), encoding="utf-8")
    root = Path(__file__).resolve().parents[2]
    subprocess.run(
        [
            sys.executable,
            str(root / "ingestion/tiktok/clean_tiktok.py"),
            "--input",
            str(raw_path),
            "--output",
            str(cleaned_path),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    reviewed = json.loads(cleaned_path.read_text())
    assert reviewed["associations"][0]["province_id"] == "da-nang"
    reviewed["metadata"]["review_scope"] = "description_only_not_video_verified"
    for video in reviewed["videos"]:
        video.update(
            {
                name: original_reviewed["videos"][0][name]
                for name in (
                    "review_basis",
                    "review_note",
                    "source_video_verified",
                    "relevance_status",
                )
            }
        )
    reviewed_path.write_text(json.dumps(reviewed), encoding="utf-8")
    batch = adapt_reviewed_tiktok_snapshot(reviewed_path, cleaned_path)
    payload = json.loads(batch.rows[0].payload_json)
    assert payload["province_id"] == "da-nang" and payload["destination_id"] == 14
    assert payload["comments"] == reviewed["comments"]
    assert (
        json.loads(adapt_reviewed_tiktok(reviewed_path, raw_path).rows[0].payload_json)[
            "destination_id"
        ]
        == 14
    )
    store = LocalObjectStore(tmp_path / "bronze")
    with pytest.raises(RuntimeError, match="staging"):
        publish_bronze(store, batch, fail_after_staging=True)
    assert not (store.root / "bronze/_manifests").exists()
    first = publish_bronze(store, batch)
    second = publish_bronze(
        store, adapt_reviewed_tiktok_snapshot(reviewed_path, cleaned_path)
    )
    assert first.row_count == 1 and first.nested_review_count == 1
    assert second.status == "already_published"
    assert second.parquet_key == first.parquet_key
