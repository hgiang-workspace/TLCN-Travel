"""Candidate correctness and write guards; synthetic records, no Spark/network."""

import copy
import importlib.util
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode

import pytest

from travel_intelligence.gold.conformed_contracts import (
    NAMESPACE,
    TABLES,
)
from travel_intelligence.gold.conformed_m1 import (
    build_candidate,
    validate_candidate,
)
from travel_intelligence.ingestion.open_meteo_capture import FIXED_PARAMETERS
from travel_intelligence.ingestion.open_meteo_request import ENDPOINT
from travel_intelligence.silver.province import (
    TravelGeography,
    TravelGeographyTaxonomy,
)
from travel_intelligence.silver.weather import digest

GEO = "vn-travel-geo:binh-duong"
LABEL = "Bình Dương"
SILVER = "fixture-silver"
COLLECTED = datetime(2020, 3, 1, tzinfo=timezone.utc)


def fixture():
    taxonomy = TravelGeographyTaxonomy(
        "fixture-travel-v1",
        "fixture-taxonomy-hash",
        (TravelGeography(GEO, LABEL, "province_like"),),
    )
    config = {
        "reporting_timezone": "Asia/Ho_Chi_Minh",
        "weather_label_mappings": [{"source_label": LABEL, "geo_id": GEO}],
    }
    pins = {
        name: {
            "table": f"travel.silver_v2.{name}",
            "snapshot_id": "6872609157556404670",
            "build_id": SILVER,
        }
        for name in ("weather", "trends")
    }
    point = digest(["weather_source_point", LABEL, 10.0, 106.0])
    uri = (
        ENDPOINT
        + "?"
        + urlencode(
            {
                "latitude": "10.0",
                "longitude": "106.0",
                "start_date": "2020-02-01",
                "end_date": "2020-02-29",
                **FIXED_PARAMETERS,
            }
        )
    )
    weather = [
        {
            "observation_sk": f"weather:{i}",
            "source_point_sk": point,
            "silver_build_id": SILVER,
            "source_date": date(2020, 2, 1) + timedelta(days=i),
            "source_date_raw": (date(2020, 2, 1) + timedelta(days=i)).isoformat(),
            "location_label_raw": LABEL,
            "latitude": 10.0,
            "longitude": 106.0,
            "source_timezone": "Asia/Ho_Chi_Minh",
            "units_verified": True,
            "date_timezone_verified": True,
            "temperature_unit": "°C",
            "rain_unit": "mm",
            "source_uri": uri,
            "source_collected_at_raw": COLLECTED.isoformat(),
            "bronze_manifest_key": "bronze/_manifests/open_meteo/fixture.json",
            "quality_codes": [],
            "temperature_2m_min_source": 10.0,
            "temperature_2m_mean_source": 20.0 + i / 10,
            "temperature_2m_max_source": 40.0,
            "rain_sum_source": 1.5,
        }
        for i in range(29)
    ]
    trends = [
        {
            "observation_sk": "trend:1",
            "silver_build_id": SILVER,
            "period_open_at_collection": False,
            "source_is_partial": None,
            "period_start": date(2020, 2, 1),
            "interest_score": 80,
            "normalization_scope": "single_keyword_full_requested_window",
            "normalization_group": "fixture-group",
            "geo_id": GEO,
            "geo_name": LABEL,
            "request_start": date(2020, 2, 1),
            "request_end": date(2020, 2, 29),
            "keyword": "du lịch Bình Dương",
            "search_geo": "VN",
            "search_property": "",
            "category": 0,
            "timezone_minutes": -420,
            "collected_at_utc": COLLECTED,
            "source_payload_hash": "fixture-payload",
        }
    ]
    kwargs = {
        "config": config,
        "taxonomy": taxonomy,
        "build_inputs": {"silver_inputs": pins, "code": "fixture"},
        "gold_run_id": "attempt-1",
        "built_at": COLLECTED,
    }
    return weather, trends, kwargs


def test_shared_dimensions_real_grain_and_measures():
    weather, trends, kwargs = fixture()
    tables, report = build_candidate(weather, trends, **kwargs)
    w = tables["fact_weather_monthly"][0]
    t = tables["fact_search_interest_monthly"][0]
    assert len(tables) == 10
    assert w["geography_sk"] == t["target_geography_sk"]
    assert w["month_sk"] == t["month_sk"] == 202002
    assert w["source_sk"] != t["source_sk"]
    assert w["geography_mapping_status"] == "source_label_reporting_only"
    assert w["temperature_mean_c"] == 21.4
    assert w["temperature_daily_mean_sum"] == pytest.approx(620.6)
    assert w["rain_sum_mm"] == 43.5
    assert w["available_days"] == 29
    assert t["source_is_partial"] is None
    assert t["interest_score"] == 80
    assert report["product_release_published"] is False
    assert tables["dim_weather_point"][0]["returned_latitude"] is None
    assert tables["dim_trends_request"][0]["search_area_geography_sk"] is None


def test_rerun_and_input_order_preserve_release_and_business_fingerprints():
    weather, trends, kwargs = fixture()
    _, before = build_candidate(weather, trends, **kwargs)
    kwargs.update(gold_run_id="attempt-2", built_at=COLLECTED + timedelta(days=1))
    _, after = build_candidate(list(reversed(weather)), trends, **kwargs)
    assert before["release_id"] == after["release_id"]
    assert before["table_content_fingerprints"] == after["table_content_fingerprints"]


def test_changed_code_or_input_pin_changes_release_identity():
    weather, trends, kwargs = fixture()
    _, before = build_candidate(weather, trends, **kwargs)
    kwargs["build_inputs"]["code"] = "changed-code"
    _, after = build_candidate(weather, trends, **kwargs)
    assert before["release_id"] != after["release_id"]


def test_unknown_weather_geography_is_null_without_losing_months():
    weather, trends, kwargs = fixture()
    kwargs["config"]["weather_label_mappings"] = []
    tables, report = build_candidate(weather, trends, **kwargs)
    assert tables["fact_weather_monthly"][0]["geography_sk"] is None
    assert tables["dim_weather_point"][0]["geography_sk"] is None
    assert report["weather_geography_status_counts"] == {"unresolved": 1}
    assert report["table_counts"]["fact_weather_monthly"] == 1


def test_open_and_explicit_partial_trends_are_excluded_unknown_partial_retained():
    weather, trends, kwargs = fixture()
    trends += [
        dict(trends[0], observation_sk="open", period_open_at_collection=True),
        dict(trends[0], observation_sk="partial", source_is_partial=True),
    ]
    tables, report = build_candidate(weather, trends, **kwargs)
    assert len(tables["fact_search_interest_monthly"]) == 1
    assert report["trends_excluded_rows"] == 2


@pytest.mark.parametrize(
    "updates,match",
    [
        ({"observation_sk": "other"}, "Duplicate request/month"),
        ({"observation_sk": "other", "keyword": "another"}, "mixes source contexts"),
        ({"observation_sk": "other", "geo_id": "unknown"}, "mixes source contexts"),
    ],
)
def test_duplicate_grain_or_conflicting_normalization_context_stops(updates, match):
    weather, trends, kwargs = fixture()
    trends.append(dict(trends[0], **updates))
    with pytest.raises(ValueError, match=match):
        build_candidate(weather, trends, **kwargs)


def test_missing_weather_day_never_becomes_a_complete_month():
    weather, trends, kwargs = fixture()
    with pytest.raises(ValueError, match="No complete eligible weather"):
        build_candidate(weather[:-1], trends, **kwargs)


def test_collection_date_role_uses_reporting_timezone_without_changing_month():
    weather, trends, kwargs = fixture()
    trends[0]["collected_at_utc"] = datetime(2020, 3, 1, 23, tzinfo=timezone.utc)
    tables, _ = build_candidate(weather, trends, **kwargs)
    t = tables["fact_search_interest_monthly"][0]
    assert t["collected_date_sk"] == 20200302
    assert t["month_sk"] == 202002


def test_foreign_key_and_redundant_source_consistency_are_checked():
    weather, trends, kwargs = fixture()
    tables, report = build_candidate(weather, trends, **kwargs)
    broken = copy.deepcopy(tables)
    broken["fact_weather_monthly"][0]["geography_sk"] = "nonexistent"
    with pytest.raises(ValueError, match="Orphan foreign key"):
        validate_candidate(broken, report["release_id"])
    broken = copy.deepcopy(tables)
    broken["fact_weather_monthly"][0]["source_sk"] = tables[
        "fact_search_interest_monthly"
    ][0]["source_sk"]
    with pytest.raises(ValueError, match="Inconsistent weather"):
        validate_candidate(broken, report["release_id"])


def load_cli():
    path = Path(__file__).resolve().parents[2] / "scripts/gold/build_conformed_m1.py"
    spec = importlib.util.spec_from_file_location("conformed_m1_cli_fixture", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_candidate_namespace_is_fixed_and_does_not_touch_old_gold():
    assert NAMESPACE == "gold_candidate_conformed_v1"
    for table in TABLES:
        ddl = table.create_sql(NAMESPACE)
        assert "travel.gold_candidate_conformed_v1." in ddl
        assert "travel.gold_v2." not in ddl


def test_64_bit_snapshots_are_retained_as_exact_strings():
    cli = load_cli()
    assert cli.snapshot_id("6872609157556404670") == "6872609157556404670"
    with pytest.raises(Exception):
        cli.snapshot_id(str(2**63))


def test_verification_sql_pins_every_relation_and_filters_release():
    cli = load_cli()
    pins = {
        table.name: {
            "table": table.qualified_name(NAMESPACE),
            "snapshot_id": "6872609157556404670",
        }
        for table in TABLES
    }
    sql = cli.foreign_key_sql(pins, "sha256:" + "a" * 64)
    assert "6872609157556404670" in sql
    assert "c.release_id = p.release_id" in sql
    calendar_reference = next(
        query
        for query in sql.split("\nUNION ALL\n")
        if "'fact_weather_monthly.month_sk'" in query
    )
    assert "p.release_id" not in calendar_reference
    assert sql.count("FOR VERSION AS OF") == 2 * len(cli.REFERENCES)
    assert "travel.gold_v2." not in sql
    assert "orphan_keys" in sql


def test_write_guard_stops_before_importing_spark(monkeypatch):
    cli = load_cli()
    monkeypatch.setattr(
        cli, "input_contract", lambda root, args: ({"fixture": True}, {}, None)
    )
    # A missing expected release must fail before Spark is imported/started.
    with pytest.raises(ValueError, match="WRITE requires"):
        cli.main(
            [
                "--weather-snapshot-id",
                "6872609157556404670",
                "--weather-build-id",
                "sha256:" + "a" * 64,
                "--trends-snapshot-id",
                "8602204462755146857",
                "--trends-build-id",
                "sha256:" + "b" * 64,
                "--execute-writes",
            ]
        )


def test_lock_is_not_stolen_and_owned_lock_is_removed(tmp_path):
    cli = load_cli()
    with cli.writer_lock(tmp_path, True):
        with pytest.raises(FileExistsError):
            with cli.writer_lock(tmp_path, True):
                pytest.fail("Should not enter a concurrent writer")
    assert not (tmp_path / "travel-gold-conformed-m1.writer.lock").exists()
