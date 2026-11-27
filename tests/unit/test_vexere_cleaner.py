import importlib.util
from pathlib import Path

import pytest

PATH = (
    Path(__file__).resolve().parents[2]
    / "ingestion/transport/data/raw/transport/clean_vexere.py"
)
spec = importlib.util.spec_from_file_location("vexere_cleaner", PATH)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def test_no_inferred_price_multiplier_or_null_column_loss():
    source = [
        {
            "transport_type": "train",
            "price_vnd": 1030,
            "duration_min": 60,
            "unknown": None,
        }
    ]
    cleaned, report = module.clean_records(source)
    assert cleaned == source
    assert "low_price_requires_source_verification" in report["issues"][0]["reasons"]


def test_trim_before_field_handling_and_keep_row_order():
    source = [
        {
            " transport_type ": " bus ",
            " price_vnd ": 1,
            "source_url": " https://example.test/ ?x =1 &y=2 ",
            "duration_min": 0,
        },
        {"transport_type": "bus", "price_vnd": 170000, "duration_min": 120},
    ]
    rows, report = module.clean_records(source)
    assert rows[0]["price_vnd"] == 1
    assert rows[0]["source_url"] == "https://example.test/?x=1&y=2"
    assert len(rows) == 2
    assert report["issue_row_count"] == 1


def test_colliding_keys_fail_instead_of_overwriting():
    with pytest.raises(ValueError, match="colliding"):
        module.clean_records([{"price_vnd": 1, " price_vnd ": 2}])


@pytest.mark.parametrize(
    ("mode", "departure", "arrival", "source", "expected"),
    [
        ("flight", "05:00", "07:10", 120, 130),
        ("flight", "23:00", "01:10", 120, 130),
        ("flight", "07:50", "08:50", 110, 60),
        ("flight", "08:00", "08:00", 60, None),
        ("flight", "25:00", "08:00", 60, None),
        ("bus", "08:00", "08:00", 300, None),
        ("bus", "08:00", "08:00", 0, None),
        ("train", "08:00", "09:00", 1500, 1500),
        ("train", "08:00", "09:00", 120, None),
    ],
)
def test_duration_policy(mode, departure, arrival, source, expected):
    row = {
        "transport_type": mode,
        "departure_time": departure,
        "arrival_time": arrival,
        "duration_min": source,
    }
    duration, basis = module.normalize_duration(row)
    assert duration == expected
    assert basis
    assert row["duration_min"] == source


@pytest.mark.parametrize(
    "departure,arrival,expected",
    [
        ("11:00", "11:30", 30),
        ("08:00", "08:00", None),
        ("06:00", "10:00", None),
        ("23:00", "01:00", None),
    ],
)
def test_no_hoi_an_next_day_assumption(departure, arrival, expected):
    row = {
        "origin": "Hồ Chí Minh",
        "destination": "Hội An",
        "transport_type": "bus",
        "departure_time": departure,
        "arrival_time": arrival,
        "duration_min": 30,
    }
    value, basis = module.normalize_duration(row)
    assert value == expected
    assert basis != "owner_assumed_next_day_hoi_an_v1"
    assert row["duration_min"] == 30
    row["destination"] = "Vũng Tàu"
    assert module.normalize_duration(row) == (value, basis)


@pytest.mark.parametrize(
    "text,expected",
    [
        ("19:20\nGa Sai Gon\n+ 2 ngày\n29h 43p\n01:03", 1783),
        ("+1 ngày\n2h10\n00:30", 130),
        ("1 ngày 2 giờ 15 phút", 1575),
        ("3h\n23:00", 180),
        ("0h\n08:30", None),
        ("+2 ngày\n19:20", None),
    ],
)
def test_card_duration_excludes_arrival_badge_and_clocks(text, expected):
    row = {"source_card_text": text, "duration_min": 9999}
    assert module.normalize_duration(row)[0] == expected
    assert row["duration_min"] == 9999


def test_unverified_route_preserved_and_flagged():
    row = {
        "destination": "Hội An",
        "route_validation_status": "unverified_requested_route",
        "source_card_text": "0h30m",
        "duration_min": 1470,
        "price_vnd": 120000,
        "crawl_date": "16-11-2026",
        "departure_date": "17-11-2026",
    }
    rows, report = module.clean_records([row])
    assert rows[0]["duration_min"] == 30
    assert rows[0]["destination"] == row["destination"]
    assert rows[0]["departure_date"] == row["departure_date"]
    assert rows[0]["crawl_date"] == row["crawl_date"]
    assert "route_requires_source_verification" in report["issues"][0]["reasons"]
