from __future__ import annotations

from datetime import date

import pytest

from travel_intelligence.gold.tripadvisor_mvp import (
    GOLD_COLUMNS,
    GOLD_TABLES,
    gold_build_id,
    payload_hash,
    validate_and_collect,
)
from travel_intelligence.silver.tripadvisor_v2 import SILVER_TABLES


def test_dim_place_contract_has_exactly_eight_business_columns():
    assert GOLD_COLUMNS["dim_place"] == (
        "place_id",
        "source_id",
        "place_name",
        "place_type_raw",
        "address_raw",
        "latitude",
        "longitude",
        "geo_id",
    )

BUILD_ID = "sha256:" + "a" * 64


def snapshots():
    return {table: index + 1 for index, table in enumerate(SILVER_TABLES)}


class FakeRow:
    def __init__(self, **values):
        self.values = values

    def asDict(self, recursive=True):
        return dict(self.values)


class FakeFrame:
    def __init__(self, rows):
        self.rows = [FakeRow(**row) for row in rows]

    def collect(self):
        return list(self.rows)


def frames(build_id=BUILD_ID):
    return {
        "dim_place": FakeFrame([{"place_id": "p1", "geo_id": "geo-1"}]),
        "fact_place_overview": FakeFrame(
            [
                {
                    "place_id": "p1",
                    "eligible_review_count": 2,
                    "positive_review_count": 1,
                    "neutral_review_count": 0,
                    "negative_review_count": 1,
                    "positive_review_share": 0.5,
                    "neutral_review_share": 0.0,
                    "negative_review_share": 0.5,
                    "gold_build_id": build_id,
                }
            ]
        ),
        "fact_place_aspect": FakeFrame(
            [
                {
                    "place_id": "p1",
                    "aspect_code": "service",
                    "aspect_review_count": 2,
                    "positive_review_count": 1,
                    "neutral_review_count": 0,
                    "negative_review_count": 1,
                    "positive_review_share": 0.5,
                    "negative_review_share": 0.5,
                    "gold_build_id": build_id,
                }
            ]
        ),
        "fact_place_trend": FakeFrame(
            [
                {
                    "place_id": "p1",
                    "month_start": date(2026, 11, 1),
                    "eligible_review_count": 2,
                    "positive_review_count": 1,
                    "neutral_review_count": 0,
                    "negative_review_count": 1,
                    "gold_build_id": build_id,
                }
            ]
        ),
    }


def test_gold_build_identity_requires_all_exact_silver_snapshots():
    first = gold_build_id(snapshots(), "silver-build")
    second = gold_build_id(dict(reversed(list(snapshots().items()))), "silver-build")
    assert first == second
    changed = snapshots()
    changed["review"] += 100
    assert gold_build_id(changed, "silver-build") != first
    with pytest.raises(ValueError, match="ten Silver"):
        gold_build_id({"review": 1}, "silver-build")


def test_review_rating_columns_are_not_in_gold_output_contract():
    assert "avg_review_rating" not in GOLD_COLUMNS["fact_place_overview"]
    assert "review_rating_scale" not in GOLD_COLUMNS["fact_place_overview"]
    assert "avg_review_rating" not in GOLD_COLUMNS["fact_place_trend"]
    assert "review_rating_scale" not in GOLD_COLUMNS["fact_place_trend"]


def test_payload_hash_is_order_independent_and_date_aware():
    rows = [
        {"place_id": "b", "month_start": date(2026, 2, 1)},
        {"place_id": "a", "month_start": date(2026, 1, 1)},
    ]
    assert payload_hash(rows, ("place_id", "month_start")) == payload_hash(
        list(reversed(rows)), ("place_id", "month_start")
    )


def test_gold_validation_checks_keys_fk_denominators_and_reconciliation():
    result = validate_and_collect(BUILD_ID, frames())
    assert set(result.row_counts) == set(GOLD_TABLES)
    assert result.validations["reconciliation"] == {
        "eligible_review_occurrences": 2,
        "review_aspect_winners": 2,
        "trend_review_occurrences": 2,
    }

    broken = frames()
    broken["fact_place_overview"] = FakeFrame(
        [
            {
                "place_id": "p1",
                "eligible_review_count": 2,
                "positive_review_count": 2,
                "neutral_review_count": 1,
                "negative_review_count": 0,
                "positive_review_share": 1.0,
                "neutral_review_share": 0.5,
                "negative_review_share": 0.0,
                "gold_build_id": BUILD_ID,
            }
        ]
    )
    with pytest.raises(ValueError, match="denominator"):
        validate_and_collect(BUILD_ID, broken)


def test_duplicate_gold_key_and_foreign_place_fail_closed():
    duplicate = frames()
    row = duplicate["dim_place"].rows[0].asDict()
    duplicate["dim_place"] = FakeFrame([row, row])
    with pytest.raises(ValueError, match="duplicate"):
        validate_and_collect(BUILD_ID, duplicate)

    foreign = frames()
    aspect = foreign["fact_place_aspect"].rows[0].asDict()
    aspect["place_id"] = "missing"
    foreign["fact_place_aspect"] = FakeFrame([aspect])
    with pytest.raises(ValueError, match="FK"):
        validate_and_collect(BUILD_ID, foreign)
