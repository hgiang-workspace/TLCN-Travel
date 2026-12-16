import json
from dataclasses import asdict
from datetime import datetime
from pathlib import Path

import pytest

from scripts.ingestion.review_vexere_routes import load_stop_crosswalk
from travel_intelligence.ingestion.bronze_read import (
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_writer import LocalObjectStore, publish_bronze
from travel_intelligence.ingestion.vexere_geography import (
    adapt_vexere_geography,
    load_geography,
)
from travel_intelligence.silver.vexere_transport import COLUMNS, normalize_transport

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def raw(tmp_path):
    value = {
        "origin": "Hồ Chí Minh",
        "destination": "Vũng Tàu",
        "operator_name": "Hoa Mai",
        "transport_type": "bus",
        "vehicle_type": "Ghế ngồi",
        "departure_time": "11:00",
        "arrival_time": "13:25",
        "duration_min": 145,
        "price_vnd": 170000,
        "crawl_date": "27-11-2026",
        "departure_date": "28-11-2026",
        "collected_at": "2026-11-27T07:14:00+00:00",
        "source": "vexere",
        "source_card_text": "11:00\n• Bến xe Miền Tây\n2h25m\n13:25\n• Bến xe Vũng Tàu",
        "route_validation_status": "unverified_requested_route",
        "source_url": "https://vexere.com/vi-VN/ve-xe-khach-tu-sai-gon-di-vung-tau-ba-ria-vung-tau-129t2131.html",
    }
    path = tmp_path / "raw.json"
    path.write_text(json.dumps([value], ensure_ascii=False))
    return path, value


def normalize(batch):
    geo = load_geography()
    return normalize_transport(
        [asdict(r) | {"manifest_key": "test"} for r in batch.rows],
        batch.input_sha256,
        set(geo.provinces),
        {did: r["province_id"] for did, r in geo.destinations.items()},
        load_stop_crosswalk(ROOT / "configs/geography/vexere_stop_crosswalk_v1.csv"),
    )


def test_geography_scope_and_unknown_destinations():
    geo = load_geography()
    assert geo.resolve("Đà Lạt", "", "destination")[:2] == ("lam-dong", 78)
    assert geo.resolve("Mũi Né", "", "destination")[:2] == ("binh-thuan", None)
    assert geo.resolve("Côn Đảo", "", "destination")[:2] == ("ba-ria-vung-tau", 88)
    assert geo.resolve("Điểm đến chưa xác định", "", "destination")[:2] == (None, None)
    assert (
        geo.resolve(
            "Đà Lạt",
            "https://vexere.com/ve-xe-khach-tu-sai-gon-di-nha-trang-khanh-hoa-129t1.html",
            "destination",
        )[2]["status"]
        == "conflict"
    )


def test_raw_preservation_identity_and_shared_writer_resume(raw, tmp_path):
    path, value = raw
    original_bytes = path.read_bytes()
    batch = adapt_vexere_geography(
        path, ingested_at=datetime.fromisoformat("2026-12-16T00:00:00+07:00")
    )
    repeat = adapt_vexere_geography(
        path, ingested_at=datetime.fromisoformat("2026-12-17T00:00:00+07:00")
    )
    payload = json.loads(batch.rows[0].payload_json)
    assert all(payload[k] == v for k, v in value.items())
    assert path.read_bytes() == original_bytes
    assert batch.batch_id == repeat.batch_id
    store = LocalObjectStore(tmp_path / "bronze")
    from datetime import date

    with pytest.raises(RuntimeError, match="simulated failure after staging"):
        publish_bronze(
            store, batch, ingest_date=date(2026, 12, 16), fail_after_staging=True
        )
    first = publish_bronze(store, batch, ingest_date=date(2026, 12, 16))
    again = publish_bronze(store, repeat, ingest_date=date(2026, 12, 17))
    assert again.manifest_key == first.manifest_key
    assert again.status != "published"
    pins = pin_bronze_objects(store, [first.manifest_key])
    assert (
        len(list(BronzeSnapshotReader(store, allowed_sources={"vexere"}).records(pins)))
        == 1
    )
    rows, report = normalize(batch)
    assert len(rows[0]) == len(COLUMNS) == 21
    assert "route_screening_method" not in rows[0]
    assert rows[0]["route_screening_status"] == "accepted"
    assert rows[0]["quality_codes"] == []
    assert report["eligible_api_rows"] == 1
    assert normalize(repeat)[0] == rows


def test_correct_route_with_bad_price_is_retained_but_ineligible(raw):
    path, value = raw
    value["price_vnd"] = None
    path.write_text(json.dumps([value]))
    rows, report = normalize(adapt_vexere_geography(path))
    assert rows[0]["route_screening_status"] == "accepted"
    assert "INVALID_PRICE" in rows[0]["quality_codes"]
    assert report["eligible_api_rows"] == 0


def test_wrong_pickup_not_accepted_just_because_requested_origin_matches(raw):
    path, value = raw
    value["source_card_text"] = value["source_card_text"].replace(
        "Bến xe Miền Tây", "Bến xe Vũng Tàu"
    )
    path.write_text(json.dumps([value]))
    rows, report = normalize(adapt_vexere_geography(path))
    assert rows[0]["origin_province_id"] == "ho-chi-minh"
    assert rows[0]["route_screening_status"] == "unresolved"
    assert report["eligible_api_rows"] == 0


def test_vexere_jobs_default_selection_and_dependencies(monkeypatch):
    dg = pytest.importorskip("dagster")
    from orchestration.dagster.definitions import defs
    from orchestration.dagster.resources import ObservationResource
    from orchestration.dagster.vexere_assets import BRONZE_KEY, SILVER_KEY

    monkeypatch.setattr(
        ObservationResource,
        "discover_tables",
        lambda _: (("silver_v2", "vexere_transport"),),
    )
    loaded = defs()
    dg.Definitions.validate_loadable(loaded)
    for name, keys in {
        "import_vexere_bronze": {BRONZE_KEY},
        "load_vexere_transport": {SILVER_KEY},
        "vexere_raw_to_silver": {BRONZE_KEY, SILVER_KEY},
    }.items():
        job = loaded.resolve_job_def(name)
        assert job.asset_layer.executable_asset_keys == keys
        dg.validate_run_config(job, {})
    assert BRONZE_KEY in loaded.resolve_asset_graph().get(SILVER_KEY).parent_keys
