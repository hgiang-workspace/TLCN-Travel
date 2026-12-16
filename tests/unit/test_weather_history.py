import csv
import hashlib
import json
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone

import pytest

from travel_intelligence.ingestion import weather_history as history
from travel_intelligence.ingestion.bronze_read import pin_bronze_objects
from travel_intelligence.ingestion.bronze_writer import LocalObjectStore, publish_bronze
from travel_intelligence.ingestion.weather_archive import adapt_archive


def test_coordinate_selection_covers_63_provinces_without_merging_the_island():
    root = history.COORDINATES.parents[3]
    catalog = {
        name: list(
            csv.DictReader(
                (root / f"configs/geography/{name}.csv").read_text().splitlines()
            )
        )
        for name in ["province", "destination"]
    }
    catalog["province"] = [r for r in catalog["province"] if not r["valid_to"]]
    for row in catalog["destination"]:
        row["destination_id"] = int(row["destination_id"])
    targets = history.targets_from_catalog(catalog)
    assert len(targets) == len({t["province_id"] for t in targets}) == 63
    assert (
        next(t for t in targets if t["province_id"] == "ba-ria-vung-tau")[
            "destination_id"
        ]
        == 63
    )
    assert (
        next(t for t in targets if t["province_id"] == "kien-giang")[
            "location_label_raw"
        ]
        == "Kiên Giang"
    )
    assert (
        next(t for t in targets if t["province_id"] == "an-giang")["location_label_raw"]
        == "An Giang"
    )


def test_missing_windows_do_not_fetch_existing_dates():
    days = [date(2026, 12, 1), date(2026, 12, 3), date(2026, 12, 4)]
    assert list(history.request_windows(days)) == [
        (days[0], days[0]),
        (days[1], days[2]),
    ]
    windows = list(
        history.request_windows(
            [date(2020, 1, 1) + timedelta(days=n) for n in range(70)]
        )
    )
    assert all((b - a).days < 31 for a, b in windows)
    with pytest.raises(ValueError, match="five days"):
        history.scope_for(datetime(2026, 12, 16, tzinfo=timezone.utc), end="2026-12-12")


def test_native_bronze_maps_to_nine_fields_and_reuses_the_first_value(tmp_path):
    from tests.unit.test_weather_archive_bronze import native_fixture

    run = native_fixture(tmp_path)
    store = LocalObjectStore(tmp_path / "objects")
    batch = adapt_archive(run)
    batch = replace(
        batch,
        rows=tuple(
            replace(r, ingested_at="2026-12-16T00:00:00+00:00") for r in batch.rows
        ),
    )
    result = publish_bronze(store, batch)
    pins = pin_bronze_objects(store, [result.manifest_key])
    path = tmp_path / "points.csv"
    path.write_text("Fixture label 0;10.0;106.0\n")
    catalog = {
        "province": [{"province_id": "fixture", "name": "Fixture label 0"}],
        "destination": [
            {
                "province_id": "fixture",
                "name": "Fixture label 0",
                "destination_id": 1,
                "destination_type": "province",
            }
        ],
    }
    cutoff = datetime(2026, 12, 16, tzinfo=timezone.utc)
    scope = history.scope_for(cutoff, "2020-01-01", "2020-01-02")
    rows = history.read_history(store, pins + pins, catalog, scope, cutoff, path)
    assert len(rows) == 2 and all(len(row) == 9 for row in rows)
    assert rows[0]["latitude"] == 10.0 and rows[0]["longitude"] == 106.0
    assert all(
        row["temperature_min_c"]
        <= row["temperature_mean_c"]
        <= row["temperature_max_c"]
        for row in rows
    )


def test_access_denied_is_not_retried(tmp_path, monkeypatch):
    point = {
        "province_id": "fixture",
        "destination_id": 1,
        "location_label_raw": "Fixture",
        "latitude": 10.0,
        "longitude": 106.0,
    }
    path = tmp_path / "points.csv"
    path.write_text("Fixture;10.0;106.0\n")
    monkeypatch.setattr(history, "COORDINATES", path)
    calls = []

    def deny(url, timeout):
        calls.append(url)
        return 429, url, b'{"error":true,"reason":"quota"}', {}

    with pytest.raises(history.WeatherCaptureError) as error:
        history.collect(
            point,
            date(2020, 1, 1),
            date(2020, 1, 2),
            datetime(2026, 12, 16, tzinfo=timezone.utc),
            tmp_path / "capture",
            fetcher=deny,
        )
    assert error.value.status == 429 and len(calls) == 1


def test_definitions_register_new_table_once(monkeypatch):
    dg = pytest.importorskip("dagster")
    from orchestration.dagster.definitions import defs
    from orchestration.dagster.resources import ObservationResource
    from orchestration.dagster.weather_history_assets import BRONZE_KEY, SILVER_KEY

    monkeypatch.setattr(
        ObservationResource,
        "discover_tables",
        lambda _: (("silver_v2", "weather_history"),),
    )
    loaded = defs()
    dg.Definitions.validate_loadable(loaded)
    job = loaded.resolve_job_def("weather_history_pipeline")
    dg.validate_run_config(job, {})
    assert job.asset_layer.executable_asset_keys == {BRONZE_KEY, SILVER_KEY}
    assert BRONZE_KEY in loaded.resolve_asset_graph().get(SILVER_KEY).parent_keys


def test_only_trailing_nulls_allow_prefix_retry(tmp_path):
    body = {
        "daily": {
            "time": ["2026-12-10", "2026-12-11"],
            "temperature_2m_min": [20, None],
            "temperature_2m_mean": [25, None],
            "temperature_2m_max": [30, None],
            "rain_sum": [0, None],
        }
    }
    path = tmp_path / "response.json"

    def summary():
        raw = json.dumps(body).encode()
        path.write_bytes(raw)
        return {
            "items": [
                {
                    "http_status": 200,
                    "error": "ValueError: Missing or nonfinite weather value: 2026-12-11",
                    "point_directory": str(tmp_path),
                    "response_sha256": hashlib.sha256(raw).hexdigest(),
                }
            ]
        }

    assert history.available_prefix(summary()) == date(2026, 12, 10)
    body["daily"]["rain_sum"] = [-1, None]
    assert history.available_prefix(summary()) is None
