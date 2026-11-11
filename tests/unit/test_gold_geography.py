from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone

import pytest

import travel_intelligence.silver.province as province_module
from travel_intelligence.gold.geography import GeographyError, plan_scd2, validate_scd2
from travel_intelligence.silver.province import (
    TravelGeography,
    TravelGeographyTaxonomy,
    load_travel_geography_taxonomy,
)


def taxonomy(*rows: tuple[str, str, str]) -> TravelGeographyTaxonomy:
    return TravelGeographyTaxonomy(
        "test-v1",
        "sha256:test",
        tuple(TravelGeography(*row) for row in rows),
    )


TIME_1 = datetime(2026, 1, 1, tzinfo=timezone.utc)
TIME_2 = datetime(2026, 2, 1, tzinfo=timezone.utc)


def test_approved_taxonomy_has_exactly_64_unique_product_nodes():
    value = load_travel_geography_taxonomy()
    assert len(value.geographies) == 64
    assert len({row.geo_id for row in value.geographies}) == 64
    assert {row.geo_id for row in value.geographies} >= {
        "vn-travel-geo:phu-quoc",
        "vn-travel-geo:vung-tau",
        "vn-travel-geo:ho-chi-minh",
        "vn-travel-geo:thua-thien-hue",
    }
    assert next(
        row.geo_kind
        for row in value.geographies
        if row.geo_id == "vn-travel-geo:phu-quoc"
    ) == "island_destination"


def test_taxonomy_loader_rejects_duplicate_ids_and_invalid_aliases(monkeypatch):
    original = province_module.load_yaml(province_module.PROVINCE_RULE_PATH)
    duplicate_id = deepcopy(original)
    duplicate_id["geographies"][1]["geo_id"] = duplicate_id["geographies"][0][
        "geo_id"
    ]
    monkeypatch.setattr(province_module, "load_yaml", lambda _path: duplicate_id)
    with pytest.raises(ValueError, match="unique"):
        province_module.load_travel_geography_taxonomy()

    invalid_alias = deepcopy(original)
    invalid_alias["aliases"]["invalid-test-alias"] = "Not a canonical geography"
    monkeypatch.setattr(province_module, "load_yaml", lambda _path: invalid_alias)
    with pytest.raises(ValueError, match="alias target"):
        province_module.load_travel_geography_taxonomy()


def test_initial_load_assigns_sorted_persistent_keys():
    plan = plan_scd2(
        (),
        taxonomy(
            ("geo:b", "B", "province_like"),
            ("geo:a", "A", "city_destination"),
        ),
        effective_at=TIME_1,
    )
    assert plan.status == "INITIAL"
    assert [(row["geo_id"], row["geography_sk"]) for row in plan.inserts] == [
        ("geo:a", 1),
        ("geo:b", 2),
    ]
    validate_scd2(plan.inserts)


def test_identical_rerun_is_a_noop_and_preserves_surrogate_keys():
    initial = plan_scd2(
        (), taxonomy(("geo:a", "A", "province_like")), effective_at=TIME_1
    )
    rerun = plan_scd2(
        initial.inserts,
        taxonomy(("geo:a", "A", "province_like")),
        effective_at=TIME_2,
    )
    assert rerun.status == "SKIP_IDENTICAL"
    assert not rerun.inserts and not rerun.closes


def test_changed_attributes_close_then_insert_a_new_surrogate_key():
    initial = plan_scd2(
        (), taxonomy(("geo:a", "A", "province_like")), effective_at=TIME_1
    )
    changed = plan_scd2(
        initial.inserts,
        taxonomy(("geo:a", "A renamed", "city_destination")),
        effective_at=TIME_2,
    )
    assert changed.status == "SCD2_CHANGE"
    assert changed.closes[0]["geography_sk"] == 1
    assert changed.closes[0]["effective_to_utc"] == TIME_2.replace(tzinfo=None)
    assert changed.inserts[0]["geography_sk"] == 2
    assert changed.inserts[0]["is_current"] is True
    validate_scd2((*changed.closes, *changed.inserts))


def test_new_and_removed_nodes_preserve_history():
    initial = plan_scd2(
        (),
        taxonomy(
            ("geo:a", "A", "province_like"),
            ("geo:b", "B", "province_like"),
        ),
        effective_at=TIME_1,
    )
    changed = plan_scd2(
        initial.inserts,
        taxonomy(("geo:a", "A", "province_like"), ("geo:c", "C", "market_area")),
        effective_at=TIME_2,
    )
    assert [row["geo_id"] for row in changed.closes] == ["geo:b"]
    assert [(row["geo_id"], row["geography_sk"]) for row in changed.inserts] == [
        ("geo:c", 3)
    ]


def test_invalid_timestamp_and_overlapping_history_fail_closed():
    initial = plan_scd2(
        (), taxonomy(("geo:a", "A", "province_like")), effective_at=TIME_1
    )
    with pytest.raises(GeographyError, match="advance"):
        plan_scd2(
            initial.inserts,
            taxonomy(("geo:a", "Changed", "province_like")),
            effective_at=TIME_1,
        )
    invalid = dict(initial.inserts[0], effective_to_utc=None, is_current=False)
    with pytest.raises(GeographyError, match="is_current"):
        validate_scd2((invalid,))
