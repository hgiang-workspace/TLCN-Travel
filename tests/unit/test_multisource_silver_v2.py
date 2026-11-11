from __future__ import annotations

from copy import deepcopy
from datetime import date
from decimal import Decimal

import pytest

from travel_intelligence.ingestion.multisource import (
    adapt_foody,
    adapt_tiktok,
    adapt_vexere,
)
from travel_intelligence.silver.multisource_v2 import (
    MULTISOURCE_TABLES,
    SPARK_SCHEMAS,
    MultiSourceBronzeRecord,
    PreparedMultiSourceRows,
    create_spark_dataframes,
    payload_hashes,
    prepare_multisource_rows,
    validate_multisource_rows,
)
from travel_intelligence.silver.normalization import source_record_id


def record(source: str, row_index: int, payload: dict):
    return MultiSourceBronzeRecord(
        source,
        f"batch-{source}",
        row_index,
        {
            "foody": payload.get("source_url", "foody-id"),
            "tiktok": payload.get("video_id", "video-id"),
            "vexere": f"offer-{row_index}",
        }[source],
        payload,
    )


def foody_payload():
    return {
        "name": "Quán Việt",
        "entity_type": "quan an",
        "province": "TP. HCM",
        "city": "Hồ Chí Minh",
        "district": "Quận 1",
        "address": "1 Đường A",
        "lat": 10.1,
        "lng": 106.1,
        "rating_avg": 8,
        "rating_quality": 8.5,
        "rating_price": None,
        "rating_service": 7,
        "rating_location": 9,
        "review_count": 12,
        "price_min": 12000,
        "price_max": None,
        "open_time": "08:00",
        "close_time": "22:00",
        "source_url": "https://example.test/foody/1",
    }


def tiktok_payload():
    return {
        "video_id": "video-1",
        "video_url": "https://example.test/video/1",
        "description": "Café ở Đà Nẵng",
        "keyword": "cafe",
        "category": "food",
        "province": "Đà Nẵng",
        "hashtags": ["cafe", "danang"],
        "crawl_time": "2026-09-24T22:44:49.286774",
        "like_count": 50,
        "comment_count": 99,
        "share_count": None,
        "comments": [
            {"comment_id": "duplicate-id", "text": "Đẹp"},
            {"comment_id": "duplicate-id", "text": "很好"},
        ],
    }


def vexere_payload():
    return {
        "origin": "Hồ Chí Minh",
        "destination": "Vũng Tàu",
        "operator_name": "Hoa Mai",
        "transport_type": "bus",
        "vehicle_type": "Ghế ngồi",
        "departure_time": "23:00",
        "arrival_time": "01:25",
        "duration_min": 145,
        "price_vnd": 170000,
        "crawl_date": "27-09-2026",
        "source_url": "https://example.test/route?date=27-09-2026",
    }


def prepared():
    return prepare_multisource_rows(
        [
            record("foody", 0, foody_payload()),
            record("tiktok", 0, tiktok_payload()),
            record("vexere", 0, vexere_payload()),
        ]
    )


def test_final_names_keys_and_no_business_version_columns():
    rows = prepared()
    assert tuple(rows.tables) == MULTISOURCE_TABLES
    expected_keys = {
        "foody_place": "foody_place_sk",
        "tiktok_video": "tiktok_video_sk",
        "tiktok_comment": "tiktok_comment_sk",
        "vexere_offer": "vexere_offer_sk",
    }
    for table, key in expected_keys.items():
        assert key in rows.tables[table][0]
        assert all(
            column not in rows.tables[table][0]
            for column in ("silver_build_id", "is_current", "effective_from_utc")
        )


def test_occurrence_key_golden_vectors():
    rows = prepared().tables
    assert rows["foody_place"][0]["foody_place_sk"] == (
        "sha256:2d8214aba3bb726aac7598b0825213ea512f940475931367c29d9f4cc625899a"
    )
    assert rows["tiktok_video"][0]["tiktok_video_sk"] == (
        "sha256:c51edf8c14219d162a0e6257693813c601a075db0e046194cc30bbeca1638541"
    )
    assert [row["tiktok_comment_sk"] for row in rows["tiktok_comment"]] == [
        "sha256:32ebcd41569b78c9ff9bc90cd6b26648a72f4e4fbbfdc424745a46a64c2bccef",
        "sha256:7e401d6eba2880061c41a377f6b7b911822c19e51a9625c90ad1a5b544c2ff51",
    ]
    assert rows["vexere_offer"][0]["vexere_offer_sk"] == (
        "sha256:3c9bd50661815dca94a78dee9898883f191e208b7e2c73f590b59a0f0767efb3"
    )


def test_foody_preserves_audited_columns_nulls_and_physical_types():
    row = prepared().tables["foody_place"][0]
    assert row["source_rating"] == 8.0
    assert row["source_review_count"] == 12
    assert row["rating_price"] is None
    assert row["price_min_raw"] == Decimal("12000.00")
    assert row["price_max_raw"] is None
    assert row["source_record_sk"] == source_record_id("foody", "batch-foody", 0)


def test_tiktok_parent_key_count_semantics_and_duplicate_occurrences():
    first = record("tiktok", 0, tiktok_payload())
    second = record("tiktok", 1, deepcopy(tiktok_payload()))
    rows = prepare_multisource_rows([first, second])
    videos = rows.tables["tiktok_video"]
    comments = rows.tables["tiktok_comment"]

    assert len(videos) == 2
    assert len({row["tiktok_video_sk"] for row in videos}) == 2
    assert {row["source_video_id"] for row in videos} == {"video-1"}
    assert len(comments) == 4
    assert len({row["tiktok_comment_sk"] for row in comments}) == 4
    assert {row["source_comment_id_raw"] for row in comments} == {"duplicate-id"}
    assert {row["tiktok_video_sk"] for row in comments} == {
        row["tiktok_video_sk"] for row in videos
    }
    assert all(row["reported_comment_count"] == 99 for row in videos)
    assert all(row["collected_comment_count"] == 2 for row in videos)
    assert all(row["crawl_time_raw"].endswith("286774") for row in videos)


def test_vexere_preserves_raw_schedule_and_crawl_date_semantics():
    row = prepared().tables["vexere_offer"][0]
    assert row["departure_time_raw"] == "23:00"
    assert row["arrival_time_raw"] == "01:25"
    assert row["crawl_date_raw"] == "27-09-2026"
    assert row["crawl_date"] == date(2026, 9, 27)
    assert row["price_vnd"] == Decimal("170000.00")
    assert "service_date" not in row


def test_adapter_rows_feed_the_new_transform_without_read_order_keys(tmp_path):
    foody = foody_payload()
    tiktok = tiktok_payload()
    vexere = vexere_payload()
    import json

    paths = {}
    for source, payload in (("foody", foody), ("tiktok", tiktok), ("vexere", vexere)):
        path = tmp_path / f"{source}.json"
        path.write_text(json.dumps([payload], ensure_ascii=False), encoding="utf-8")
        paths[source] = path
    bronze_rows = [
        MultiSourceBronzeRecord.from_bronze_row(adapt_foody(paths["foody"]).rows[0]),
        MultiSourceBronzeRecord.from_bronze_row(adapt_tiktok(paths["tiktok"]).rows[0]),
        MultiSourceBronzeRecord.from_bronze_row(adapt_vexere(paths["vexere"]).rows[0]),
    ]
    rows = prepare_multisource_rows(bronze_rows)
    assert {table: len(values) for table, values in rows.tables.items()} == {
        "foody_place": 1,
        "tiktok_video": 1,
        "tiktok_comment": 2,
        "vexere_offer": 1,
    }


def test_same_inputs_have_identical_rows_keys_and_payload_hashes():
    first = prepared()
    second = prepare_multisource_rows(
        [
            record("vexere", 0, vexere_payload()),
            record("tiktok", 0, tiktok_payload()),
            record("foody", 0, foody_payload()),
        ]
    )
    assert first == second
    assert payload_hashes(first) == payload_hashes(second)


def test_duplicate_bronze_occurrence_and_broken_parent_fail_closed():
    item = record("tiktok", 0, tiktok_payload())
    with pytest.raises(ValueError, match="duplicate Bronze occurrence"):
        prepare_multisource_rows([item, item])

    rows = prepared()
    tables = dict(rows.tables)
    tables["tiktok_comment"] = (
        dict(tables["tiktok_comment"][0], tiktok_video_sk="missing"),
    )
    with pytest.raises(ValueError, match="broken tiktok_video"):
        validate_multisource_rows(PreparedMultiSourceRows(tables))


@pytest.mark.parametrize(
    "mutator,error",
    [
        (lambda p: p.update(price_min=999, price_max=1), "price_min"),
        (lambda p: p.update(lat=100), "coordinates"),
    ],
)
def test_invalid_foody_values_fail_closed(mutator, error):
    payload = foody_payload()
    mutator(payload)
    with pytest.raises(ValueError, match=error):
        prepare_multisource_rows([record("foody", 0, payload)])


def test_invalid_tiktok_nested_shape_and_vexere_date_fail_closed():
    payload = tiktok_payload()
    payload["hashtags"] = ["valid", 1]
    with pytest.raises(ValueError, match="hashtags"):
        prepare_multisource_rows([record("tiktok", 0, payload)])

    offer = vexere_payload()
    offer["crawl_date"] = "2026-09-27"
    with pytest.raises(ValueError, match="DD-MM-YYYY"):
        prepare_multisource_rows([record("vexere", 0, offer)])


def test_spark_dataframe_creation_is_explicit_and_non_writing():
    calls = []

    class Spark:
        def createDataFrame(self, rows, schema):
            calls.append((rows, schema))
            return {"rows": rows, "schema": schema}

    frames = create_spark_dataframes(Spark(), prepared())
    assert tuple(frames) == MULTISOURCE_TABLES
    assert len(calls) == 4
    assert [call[1] for call in calls] == [
        SPARK_SCHEMAS[table] for table in MULTISOURCE_TABLES
    ]
    assert all("write" not in frame for frame in frames.values())
