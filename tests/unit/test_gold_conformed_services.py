"""Service grain and identity rules on synthetic records, without Spark/network."""

import copy
import importlib.util
import json
import re
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from travel_intelligence.gold.conformed_m1 import build_candidate
from travel_intelligence.gold.conformed_services import (
    build_services,
    validate_services,
)
from travel_intelligence.gold.conformed_services_contracts import TABLES
from travel_intelligence.silver.province import load_province_rules

ROOT = Path(__file__).resolve().parents[2]


def load_file(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def fixture():
    base_fixture = load_file(
        "conformed_base_fixture", "tests/unit/test_gold_conformed_m1.py"
    )
    weather, trends, kwargs = base_fixture.fixture()
    inputs = kwargs["build_inputs"]
    silver = inputs["silver_inputs"]["weather"]["build_id"]
    policy = json.loads(
        (ROOT / "configs/gold/conformed_m2_policy.json").read_text(encoding="utf-8")
    )
    province = {
        "source_label": "Bình Dương",
        "province_id": "vn63:binh-duong",
        "province_name": "Bình Dương",
        "region_id": "south",
        "region_name": "Nam",
        "mapping_basis": "source_name_match",
    }
    context = {
        "policy": policy,
        "foody_mapping": {"Bình Dương": province},
        "province_rules": load_province_rules(),
        "geometries": {
            "vn63:binh-duong": {
                "type": "Polygon",
                "coordinates": [
                    [[100, 0], [110, 0], [110, 20], [100, 20], [100, 0]],
                ],
            }
        },
    }
    services = {
        name: []
        for name in (
            "foody_place_observation",
            "vexere_offer",
            "source_record",
            "source_place",
            "source_record_place",
            "place_rating_observation",
            "place_rating_aspect_observation",
            "place_price_observation",
            "review",
            "review_sentiment",
            "review_aspect_sentiment",
            "data_quality_issue",
        )
    }
    services["foody_place_observation"] = [
        {
            "observation_sk": "foody-observation",
            "source_record_sk": "foody-record",
            "name": "Same name",
            "entity_type_raw": "food",
            "address": "Fixture address",
            "district_raw": None,
            "province_raw": "Bình Dương",
            "city_raw": "Bình Dương",
            "latitude": 10.0,
            "longitude": 106.0,
            "rating_source": 8.0,
            "rating_scale": 10.0,
            "rating_scale_verified": True,
            "price_min_source": 100.0,
            "price_max_source": 200.0,
            "currency": "VND",
            "price_unit_verified": True,
            "review_count": 2,
            "source_url": "https://fixture.test/foody",
            "bronze_manifest_key": "fixture-manifest",
            "source_payload_hash": "fixture-hash",
        }
    ]
    services["source_record"] = [
        {
            "source_record_sk": "trip-record",
            "source_id": "tripadvisor",
            "source_uri": "https://fixture.test/trip",
        }
    ]
    services["source_place"] = [
        {
            "source_place_version_sk": "trip-version",
            "place_id": "trip-place",
            "source_id": "tripadvisor",
            "place_name": "Same name",
            "place_type_raw": "accommodation",
            "address_raw": "Fixture address",
            "district_raw": None,
            "province_raw": "Bình Dương",
            "latitude": 10.0,
            "longitude": 106.0,
            "first_seen_source_record_sk": "trip-record",
            "is_current": True,
        }
    ]
    services["source_record_place"] = [
        {
            "source_record_sk": "trip-record",
            "place_id": "trip-place",
            "mapping_status": "resolved",
        }
    ]
    services["place_rating_observation"] = [
        {
            "rating_observation_sk": "trip-rating",
            "source_record_sk": "trip-record",
            "place_id": "trip-place",
            "rating": 4.5,
            "rating_scale": None,
            "quality_status": "unvalidated_scale",
            "observed_at_utc": None,
            "review_count": 2,
        }
    ]
    services["review"] = [
        {
            "review_sk": f"review-{i}",
            "enrichment_generation_id": f"generation-{i}",
            "source_record_sk": "trip-record",
            "place_id": "trip-place",
            "review_created_at_utc": None,
        }
        for i in (1, 2)
    ]
    services["review_aspect_sentiment"] = [
        {
            "review_sk": f"review-{i}",
            "enrichment_generation_id": f"generation-{i}",
            "aspect_code": "food",
            "taxonomy_version": "1.1.0",
            "taxonomy_mapping_fingerprint": "fixture-mapping",
            "mention_count": i + 1,
            "sentiment_label": "IGNORED_INVALID_LEGACY_LABEL",
        }
        for i in (1, 2)
    ]
    services["vexere_offer"] = [
        {
            "offer_sk": f"offer-{mode}",
            "source_record_sk": f"record-{mode}",
            "operator_name": operator,
            "transport_type": mode,
            "route_screening_status": "accepted",
            "route_screening_method": "fixture-text-screen",
            "quality_codes": [],
            "price_vnd": Decimal("100000.00"),
            "duration_min": 120,
            "requested_origin": "Bình Dương",
            "requested_destination": "Unknown label",
            "departure_date": date(2020, 2, 2),
            "collected_at_utc": datetime(2020, 3, 1, tzinfo=timezone.utc),
            "vehicle_type": None,
            "pickup_raw": "Fixture pickup",
            "dropoff_raw": "Fixture dropoff",
            "source_url": "https://fixture.test/offer",
        }
        for mode, operator in [("bus", " Hãng  A "), ("train", "Tàu SE10")]
    ]
    for name, rows in services.items():
        inputs["silver_inputs"][name] = {
            "table": "travel.silver_v2." + name,
            "snapshot_id": "1",
            "build_id": silver,
        }
        for row in rows:
            row["silver_build_id"] = silver
    inputs["service_config_sha256"] = "fixture-resource-digest"
    inputs["resource_sha256"] = {
        policy["foody_mapping"]: "fixture-foody-hash",
        "configs/geography/province_aliases.yaml": "fixture-travel-hash",
    }
    core, _ = build_candidate(weather, trends, **kwargs)
    return core, services, context, inputs


def build(core, services, context, inputs):
    return build_services(core, services, context=context, build_inputs=inputs)


def test_twenty_tables_share_one_release_without_fabricating_entities_or_domains():
    tables, report = build(*fixture())
    assert len(tables) == len(TABLES) == 20
    assert tables["dim_entity"] == []
    assert len(tables["dim_domain"]) == 4
    assert len(tables["dim_source"]) == 5
    assert len(tables["dim_source_place"]) == 2
    assert {
        r["release_id"]
        for name, rows in tables.items()
        if name not in {"dim_date", "dim_month"}
        for r in rows
    } == {report["release_id"]}
    assert all(
        r["entity_sk"] is None and r["domain_sk"] is None
        for r in tables["fact_place_observation"]
    )
    assert report["canonical_entities_resolved"] == 0
    for table in TABLES:
        fields = {
            definition.strip().split()[0]
            for definition in re.split(
                r",\s*(?![^()]*\))",
                table.columns_sql,
            )
        }
        assert all(set(row) == fields for row in tables[table.name]), table.name


def test_historical_and_travel_geography_are_separate_members_of_same_dimension():
    tables, _ = build(*fixture())
    observations = tables["fact_place_observation"]
    assert observations[0]["geography_sk"] != observations[1]["geography_sk"]
    assert len(tables["dim_geography"]) == 3  # travel, historical province, region
    assert all(
        r["geography_mapping_status"] == "source_label_reporting_only"
        for r in observations
    )


def test_unknown_rating_scale_and_observation_times_are_not_filled():
    tables, report = build(*fixture())
    sources = {r["source_sk"]: r["source_id"] for r in tables["dim_source"]}
    trip = next(
        r
        for r in tables["fact_place_observation"]
        if sources[r["source_sk"]] == "tripadvisor"
    )
    assert trip["rating"] == 4.5 and trip["rating_scale"] is None
    assert trip["rating_valid"] is False
    assert trip["observed_date_sk"] is None and trip["recorded_date_sk"] is None
    assert trip["price_min"] is None and trip["price_valid"] is False
    assert report["foody"] == {
        "places": 1,
        "priced": 1,
        "rated": 1,
        "priced_and_rated": 1,
        "mapped": 1,
    }


def test_all_generations_follow_review_membership_not_one_global_generation():
    tables, report = build(*fixture())
    assert report["review_occurrences"] == 2 and report["review_generation_count"] == 2
    corpus = tables["fact_review_corpus_snapshot"][0]
    assert corpus["eligible_review_count"] == 2 and corpus["dated_review_count"] == 0
    assert corpus["recorded_date_sk"] is None
    assert len(tables["fact_review_aspect_snapshot"]) == 2
    assert report["review_aspect_occurrences"] == 2
    assert report["review_aspect_mentions"] == 5
    assert all(
        "sentiment_label" not in r for r in tables["fact_review_aspect_snapshot"]
    )


def test_mismatched_generation_aborts_instead_of_silently_dropping_aspect():
    core, services, context, inputs = fixture()
    services["review_aspect_sentiment"][0]["enrichment_generation_id"] = (
        "wrong-generation"
    )
    with pytest.raises(ValueError, match="exact generation"):
        build(core, services, context, inputs)


def test_trains_keep_service_codes_with_null_operator_and_decimal_prices():
    tables, _ = build(*fixture())
    train = next(
        r for r in tables["fact_transport_offer_snapshot"] if r["service_code_raw"]
    )
    assert train["service_code_raw"] == "SE10" and train["operator_sk"] is None
    assert train["price_vnd"] == Decimal("100000.00")
    assert train["destination_geography_sk"] is None
    assert train["requested_destination_raw"] == "Unknown label"
    assert train["requested_origin_raw"] == "Bình Dương"
    assert len(tables["dim_operator"]) == 1


def test_unmapped_route_labels_are_preserved_exactly_not_replaced_by_geography():
    core, services, context, inputs = fixture()
    services["vexere_offer"][0].update(
        requested_origin="  Nơi đi chưa map  ",
        requested_destination="Bảo Lộc - nhãn nguồn",
    )
    tables, _ = build(core, services, context, inputs)
    offer = next(
        r
        for r in tables["fact_transport_offer_snapshot"]
        if r["source_offer_id"] == "offer-bus"
    )
    assert offer["origin_geography_sk"] is None
    assert offer["destination_geography_sk"] is None
    assert offer["requested_origin_raw"] == "  Nơi đi chưa map  "
    assert offer["requested_destination_raw"] == "Bảo Lộc - nhãn nguồn"


def test_missing_requested_labels_stay_null_without_losing_eligible_offer():
    core, services, context, inputs = fixture()
    services["vexere_offer"][0].update(
        requested_origin=None, requested_destination=None
    )
    tables, _ = build(core, services, context, inputs)
    offer = next(
        r
        for r in tables["fact_transport_offer_snapshot"]
        if r["source_offer_id"] == "offer-bus"
    )
    assert offer["requested_origin_raw"] is None
    assert offer["requested_destination_raw"] is None
    assert len(tables["fact_transport_offer_snapshot"]) == 2


def test_source_operator_names_normalize_only_case_unicode_and_whitespace():
    core, services, context, inputs = fixture()
    row = copy.deepcopy(services["vexere_offer"][0])
    row.update(offer_sk="same-operator-another-offer", operator_name="hãng a")
    services["vexere_offer"].append(row)
    tables, _ = build(core, services, context, inputs)
    assert len(tables["dim_operator"]) == 1
    assert len(tables["fact_transport_offer_snapshot"]) == 3


def test_same_data_reordered_keeps_all_content_fingerprints():
    core, services, context, inputs = fixture()
    _, first = build(core, services, context, inputs)
    _, second = build(
        core, {k: list(reversed(v)) for k, v in services.items()}, context, inputs
    )
    assert first["table_content_fingerprints"] == second["table_content_fingerprints"]


def test_m2_cannot_reuse_old_release_keys_after_changing_inputs():
    core, services, context, inputs = fixture()
    changed = copy.deepcopy(inputs)
    changed["service_config_sha256"] = "changed"
    with pytest.raises(ValueError, match="same NEW release"):
        build(core, services, context, changed)


def test_broken_source_place_and_corpus_denominator_are_rejected():
    tables, report = build(*fixture())
    broken = copy.deepcopy(tables)
    broken["fact_place_observation"][0]["source_sk"] = tables["fact_place_observation"][
        1
    ]["source_sk"]
    with pytest.raises(ValueError, match="mismatched source place"):
        validate_services(broken, report["release_id"])
    broken = copy.deepcopy(tables)
    broken["fact_review_corpus_snapshot"][0]["eligible_review_count"] = 0
    with pytest.raises(ValueError, match="numerator exceeds"):
        validate_services(broken, report["release_id"])


def test_write_guard_precedes_spark_and_empty_entity_sql_stays_pinned(monkeypatch):
    cli = load_file("conformed_services_cli", "scripts/gold/build_conformed_m2.py")
    monkeypatch.setattr(
        cli, "prepare", lambda root, args: ({"synthetic": True}, {}, {}, None, {})
    )
    with pytest.raises(ValueError, match="WRITE requires"):
        cli.main(["--execute-writes"])
    pins = {
        t.name: {
            "table": t.qualified_name("gold_candidate_conformed_v1"),
            "snapshot_id": "1",
        }
        for t in TABLES
    }
    counts, fks = cli.verification_sql(
        pins, "sha256:" + "a" * 64, TABLES, cli.KEYS, cli.REFERENCES
    )
    assert "dim_entity" in counts and "FOR VERSION AS OF 1" in counts
    assert "c.release_id = p.release_id" in fks
    assert "travel.gold_v2." not in counts + fks
