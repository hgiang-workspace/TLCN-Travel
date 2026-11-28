"""Exercise supplied crawler helpers without Selenium/browser side effects."""

import ast
from datetime import date
from pathlib import Path

import pytest


@pytest.fixture
def helpers():
    path = Path(__file__).resolve().parents[2] / "ingestion/transport/vexere_crawler.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    keep = {
        "build_vexere_url",
        "parse_price",
        "parse_duration",
        "parse_train_fare",
        "location_key",
        "check_search_context",
        "is_time",
        "extract_times",
    }
    tree.body = [
        node
        for node in tree.body
        if isinstance(node, ast.Import)
        and any(a.name in {"re", "unicodedata"} for a in node.names)
        or isinstance(node, ast.ImportFrom)
        and node.module in {"urllib.parse", "decimal"}
        or isinstance(node, ast.FunctionDef)
        and node.name in keep
        or isinstance(node, ast.ClassDef)
        and node.name == "RouteMismatch"
    ]
    namespace = {}
    exec(compile(tree, str(path), "exec"), namespace)
    return namespace


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("1.030.000đ", 1030000),
        ("Từ 1.030K", 1030000),
        ("1,2 triệu", 1200000),
        ("367K", 367000),
        ("Limousine 22 phòng 03:30", None),
    ],
)
def test_price(helpers, raw, expected):
    assert helpers["parse_price"](raw) == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("2h10", 130),
        ("1 ngày 2 giờ 15 phút", 1575),
        ("7h 55p", 475),
        ("21:45 Ga Sài Gòn", None),
    ],
)
def test_duration(helpers, raw, expected):
    assert helpers["parse_duration"](raw) == expected


def test_replaces_old_date(helpers):
    from urllib.parse import parse_qs, urlsplit

    for mode in ("bus", "train", "flight"):
        url = helpers["build_vexere_url"](
            "https://vexere.com/path?date=old&date[depart]=old&date[return]=old",
            date(2026, 11, 17),
            mode,
        )
        query = parse_qs(urlsplit(url).query)
        key = "date" if mode == "bus" else "date[depart]"
        assert query[key] == ["17-11-2026" if mode == "bus" else "2026-11-17"]
        assert "date[return]" not in query


def test_rejects_old_bien_hoa_id_even_when_url_slug_says_bien_hoa(helpers):
    route = {
        "origin": "Hồ Chí Minh",
        "destination": "Biên Hòa",
        "transport_type": "bus",
    }
    context = {
        "origin": "Sài Gòn",
        "destination": "Bến xe Miền Tây",
        "date": "2026-11-24",
        "canonical": "https://vexere.com/route-129t27681.html",
    }
    with pytest.raises(helpers["RouteMismatch"]):
        helpers["check_search_context"](
            route,
            "https://vexere.com/bien-hoa-129t751.html",
            date(2026, 11, 24),
            context,
        )


def test_accepts_correct_search_context_but_does_not_claim_ticket_verified(helpers):
    route = {
        "origin": "Hồ Chí Minh",
        "destination": "Biên Hòa",
        "transport_type": "bus",
    }
    context = {
        "origin": "Sài Gòn",
        "destination": "Biên Hòa - Đồng Nai",
        "date": "2026-11-24",
        "canonical": "https://vexere.com/route-129t21741.html",
    }
    helpers["check_search_context"](
        route, "https://vexere.com/bien-hoa-129t21741.html", date(2026, 11, 24), context
    )


@pytest.mark.parametrize(
    "change",
    [
        {"origin": "Vũng Tàu"},
        {"date": "2026-11-23"},
        {"canonical": "https://vexere.com/route-129t751.html"},
        {"destination": ""},
    ],
)
def test_rejects_wrong_direction_date_canonical_or_missing_place(helpers, change):
    route = {
        "origin": "Hồ Chí Minh",
        "destination": "Biên Hòa",
        "transport_type": "bus",
    }
    context = {
        "origin": "Sài Gòn",
        "destination": "Biên Hòa - Đồng Nai",
        "date": "2026-11-24",
        "canonical": "https://vexere.com/route-129t21741.html",
    }
    context.update(change)
    with pytest.raises(helpers["RouteMismatch"]):
        helpers["check_search_context"](
            route,
            "https://vexere.com/bien-hoa-129t21741.html",
            date(2026, 11, 24),
            context,
        )


def test_arrival_badge_not_added_to_explicit_duration(helpers):
    assert helpers["parse_duration"]("+ 2 ngày\n30h 51p") == 1851


def test_train_fare_stays_paired_with_correct_seat(helpers):
    text = "Giường khoang 6\nTừ 1.299K\nGiường khoang 4\nTừ 1.746K"
    assert helpers["parse_train_fare"](text) == ("Giường khoang 6", 1299000)
