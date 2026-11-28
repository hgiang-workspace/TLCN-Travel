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
        "operator_key",
        "sample_per_operator",
        "click_more_bus",
        "position_load_more",
        "collect_operator_sample",
        "routes_from_position",
        "merge_route_records",
        "load_resume_records",
    }
    tree.body = [
        node
        for node in tree.body
        if isinstance(node, ast.Import)
        and any(a.name in {"re", "unicodedata", "json"} for a in node.names)
        or isinstance(node, ast.ImportFrom)
        and node.module in {"urllib.parse", "decimal", "collections"}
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


def sample_record(operator, card):
    return {"operator_name": operator, "source_card_text": card,
            "transport_type": "flight", "origin": "Hồ Chí Minh",
            "destination": "Đà Nẵng", "departure_date": "28-11-2026"}


def test_late_operator_is_retained_after_first_operator_fills_quota(helpers):
    records = [sample_record("A", str(index)) for index in range(20)]
    records += [sample_record("B", "other")]
    selected = helpers["sample_per_operator"](records, 5)
    assert len(selected) == 6
    assert selected[-1]["operator_name"] == "B"


def test_exact_repeated_cards_are_deduplicated_not_prices_or_urls(helpers):
    first = sample_record(" A ", "card one")
    first.update(price_vnd=100000, source_url="https://vexere.com/same")
    second = sample_record("a", "card two")
    second.update(price_vnd=100000, source_url="https://vexere.com/same")
    other = sample_record("B", "card three")
    assert helpers["sample_per_operator"]([first, dict(first), second, other], 5) == [first, second, other]
    assert helpers["sample_per_operator"]([first, second, other], 1) == [first, other]


def test_per_operator_sampling_requires_positive_limit(helpers):
    with pytest.raises(ValueError):
        helpers["sample_per_operator"]([], 0)


def scanner_namespace(helpers, snapshots, restricted_after_first=False):
    from types import SimpleNamespace

    class Clock:
        value = 0.0

        def monotonic(self):
            self.value += 0.01
            return self.value

        def sleep(self, duration):
            self.value += duration

    class Restricted(RuntimeError):
        pass

    class BrowserError(RuntimeError):
        pass

    class Driver:
        index = 0

        def execute_script(self, script, *args):
            self.index = min(self.index + 1, len(snapshots) - 1)

    driver = Driver()

    def check_access(value):
        if restricted_after_first and value.index > 0:
            raise Restricted("verification required")

    helpers.update({
        "time": Clock(), "logger": SimpleNamespace(info=lambda *args: None, warning=lambda *args: None),
        "StaleElementReferenceException": BrowserError,
        "WebDriverException": BrowserError, "AccessRestricted": Restricted,
        "check_access": check_access, "verify_search_context": lambda *args: None,
        "find_cards": lambda value, mode: [SimpleNamespace(text=row["source_card_text"], record=row) for row in snapshots[value.index]],
        "extract_records": lambda cards, *args: [card.record for card in cards],
    })
    return driver, Restricted


def test_scan_handles_replaced_cards_with_same_dom_count_and_keeps_late_operator(helpers):
    first = sample_record("A", "first")
    later = sample_record("B", "second")
    driver, _ = scanner_namespace(helpers, [[first], [later]])
    progress, report = [], {}
    result = helpers["collect_operator_sample"](
        driver, {"transport_type": "flight"}, "https://vexere.com/test", date(2026, 11, 28),
        per_operator=1, max_rounds=8, scan_timeout=120,
        on_progress=lambda rows: progress.append(list(rows)), report=report,
    )
    assert result == [first, later]
    assert progress[-1] == [first, later]
    assert report["observed_named_operators_or_services"] == 2
    assert report["coverage_complete"] is False
    assert report["stop_reason"] == "no_new_visible_cards_not_proven_complete"


def test_scan_keeps_checkpoint_before_access_restriction(helpers):
    first = sample_record("A", "first")
    driver, restricted = scanner_namespace(helpers, [[first], [sample_record("B", "second")]], True)
    progress, report = [], {}
    with pytest.raises(restricted):
        helpers["collect_operator_sample"](
            driver, {"transport_type": "flight"}, "https://vexere.com/test", date(2026, 11, 28),
            per_operator=5, max_rounds=8, scan_timeout=120,
            on_progress=lambda rows: progress.append(list(rows)), report=report,
        )
    assert progress == [[first]]
    assert report["stop_reason"] == "access_restricted"
    assert report["retained_records"] == 1


def bus_control_namespace(helpers, failures):
    """Simulate blocked clicks without Selenium or browser side effects."""
    from types import SimpleNamespace

    class Intercepted(RuntimeError):
        pass

    driver, restricted = scanner_namespace(helpers, [[sample_record("A", "first")]])
    calls = []
    remaining = list(failures)

    def click():
        calls.append("click")
        if remaining and remaining.pop(0):
            raise Intercepted("overlay or layout not ready")

    def find_elements(*args):
        calls.append("find")
        return [SimpleNamespace(is_displayed=lambda: True, is_enabled=lambda: True,
                                click=click)]

    driver.find_elements = find_elements
    helpers["By"] = SimpleNamespace(XPATH="xpath")
    helpers["ElementClickInterceptedException"] = Intercepted
    helpers["capture_click_debug"] = lambda *args: None
    helpers["position_load_more"] = lambda *args: "ready"
    return driver, calls, restricted


def test_load_more_reacquires_control_after_intercepted_click(helpers):
    driver, calls, _ = bus_control_namespace(helpers, [True, False])
    status = helpers["click_more_bus"](
        driver, {"transport_type": "bus"}, "https://vexere.com/test",
        date(2026, 11, 28), 120,
    )
    assert status == "clicked"
    assert calls == ["find", "click", "find", "click"]


def test_repeated_blocked_clicks_keep_partial_records_and_honest_stop_reason(helpers):
    driver, calls, _ = bus_control_namespace(helpers, [True, True, True])
    progress, report = [], {}
    result = helpers["collect_operator_sample"](
        driver, {"transport_type": "bus"}, "https://vexere.com/test", date(2026, 11, 28),
        per_operator=5, max_rounds=8, scan_timeout=120,
        on_progress=lambda rows: progress.append(list(rows)), report=report,
    )
    assert len(result) == 1
    assert progress == [result]
    assert calls.count("click") == 3
    assert report["stop_reason"] == "load_more_click_intercepted"
    assert report["coverage_complete"] is False


def test_load_more_does_not_click_after_deadline(helpers):
    driver, calls, _ = bus_control_namespace(helpers, [])
    assert helpers["click_more_bus"](
        driver, {}, "https://vexere.com/test", date(2026, 11, 28), 0,
    ) == "scan_timeout"
    assert calls == []


def test_load_more_stops_before_click_on_access_restriction(helpers):
    driver, calls, restricted = bus_control_namespace(helpers, [])

    def deny_access(*args):
        raise restricted("verification required")

    helpers["check_access"] = deny_access
    with pytest.raises(restricted):
        helpers["click_more_bus"](
            driver, {}, "https://vexere.com/test", date(2026, 11, 28), 120,
        )
    assert calls == []


def test_intercepted_click_captures_evidence_once_without_extra_clicks(helpers):
    driver, calls, _ = bus_control_namespace(helpers, [True, True, True])
    captures = []
    helpers["capture_click_debug"] = lambda *args: captures.append(args)
    route = {"transport_type": "bus"}
    status = helpers["click_more_bus"](
        driver, route, "https://vexere.com/test", date(2026, 11, 28), 120,
    )
    assert status == "load_more_click_intercepted"
    assert len(captures) == 1
    assert captures[0][0] is driver
    assert captures[0][2] == route
    assert calls.count("click") == 3


def test_never_clicks_a_button_that_stays_outside_viewport(helpers):
    driver, calls, _ = bus_control_namespace(helpers, [])
    helpers["position_load_more"] = lambda *args: "load_more_not_in_viewport"
    status = helpers["click_more_bus"](
        driver, {}, "https://vexere.com/test", date(2026, 11, 28), 120,
    )
    assert status == "load_more_not_in_viewport"
    assert calls.count("click") == 0


def test_position_waits_for_stable_hit_target_and_requests_instant_scroll(helpers):
    driver, _ = scanner_namespace(helpers, [[]])
    scripts = []
    states = iter([
        {"visible": False, "unobstructed": False, "rect": [783, 6705, 144, 35]},
        {"visible": True, "unobstructed": True, "rect": [783, 290, 144, 35]},
        {"visible": True, "unobstructed": True, "rect": [783, 290, 144, 35]},
    ])

    def execute(script, button):
        scripts.append(script)
        return None if "scrollIntoView" in script else next(states)

    driver.execute_script = execute
    assert helpers["position_load_more"](driver, object(), 120) == "ready"
    assert "behavior: 'instant'" in scripts[0]
    assert len(scripts) == 4


def test_position_does_not_accept_a_visible_but_occluded_button(helpers):
    driver, _ = scanner_namespace(helpers, [[]])
    driver.execute_script = lambda script, button: (
        None if "scrollIntoView" in script else
        {"visible": True, "unobstructed": False, "rect": [783, 290, 144, 35]}
    )
    assert helpers["position_load_more"](driver, object(), 120) == "load_more_occluded"


def test_continuation_includes_interrupted_route_and_preserves_input(helpers):
    routes = [{"number": index} for index in range(1, 122)]
    remaining = helpers["routes_from_position"](routes, 56)
    assert len(remaining) == 66
    assert remaining[0]["number"] == 56
    assert remaining[-1]["number"] == 121
    assert len(routes) == 121
    assert helpers["routes_from_position"](routes, 121) == [routes[-1]]


@pytest.mark.parametrize("start", [0, -1, 122])
def test_continuation_rejects_out_of_range_position(helpers, start):
    with pytest.raises(ValueError):
        helpers["routes_from_position"](list(range(121)), start)


def test_resume_preserves_old_evidence_and_applies_quota_across_runs(helpers):
    old = sample_record("A", "existing")
    old["collected_at"] = "original-time"
    repeat = dict(old, collected_at="new-time")
    new = sample_record("a", "new-card")
    excess = sample_record("A", "third-card")
    other = sample_record("B", "other-carrier")
    before = [dict(old)]
    result = helpers["merge_route_records"]([old], [repeat, new, excess, other], 2)
    assert result == [old, new, other]
    assert result[0]["collected_at"] == "original-time"
    assert [old] == before
    assert helpers["merge_route_records"](result, [repeat, new, excess, other], 2) == result


def test_resume_does_not_merge_cards_between_destinations(helpers):
    old = sample_record("A", "same-text")
    another_route = dict(old, destination="Other destination")
    assert helpers["merge_route_records"]([old], [another_route], 1) == [old, another_route]


def test_resume_keeps_old_rows_even_when_old_quota_was_larger(helpers):
    old = [sample_record("A", str(index)) for index in range(5)]
    assert helpers["merge_route_records"](old, [sample_record("A", "new")], 3) == old


def test_resume_rejects_mixed_departure_dates_without_writing(helpers, tmp_path):
    import json

    path = tmp_path / "old.json"
    rows = [dict(sample_record("A", "first"), source="vexere"),
            dict(sample_record("A", "second"), source="vexere", departure_date="29-11-2026")]
    path.write_text(json.dumps(rows), encoding="utf-8")
    before = path.read_bytes()
    with pytest.raises(ValueError, match="date mismatch"):
        helpers["load_resume_records"](path, date(2026, 11, 28))
    assert path.read_bytes() == before
