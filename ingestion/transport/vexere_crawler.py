"""Collect Vexere observations for tomorrow or an explicit continuation date.

Default: PLAN only.
Run collection explicitly with --execute-crawl.

Origin/destination are requested search locations, not verified ticket geography.
Raw card text is preserved for subsequent route verification.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import re
import time
import unicodedata
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

from selenium import webdriver
from selenium.common.exceptions import (
    ElementClickInterceptedException,
    InvalidSessionIdException,
    StaleElementReferenceException,
    TimeoutException,
    WebDriverException,
)
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By

CURRENT_DIR = Path(__file__).resolve().parent
ROUTE_FILE = CURRENT_DIR / "transport_routes.csv"
OUTPUT_DIR = CURRENT_DIR / "data" / "raw" / "transport"
LOG_FILE = CURRENT_DIR / "logs" / "vexere_crawler.log"

VIETNAM_TZ = timezone(timedelta(hours=7))
SOURCE = "vexere"

TICKET_WAIT_TIMEOUT = 25
ROUTE_DELAY = 5
MAX_LOAD_MORE_CLICKS = 10

SELECTORS = {
    "bus": ("div.ticket",),
    "train": (
        '[class*="TrainTicketItem__Container"]',
        '[class*="TrainTicketItem__Wrapper"]',
    ),
    "flight": (
        '[class*="FlightTicketItem__FlightTicketItemContainer"]',
        '[class*="FlightTicketItem"]',
    ),
}

logger = logging.getLogger(__name__)


class AccessRestricted(RuntimeError):
    """Stop collection when the source requires verification."""


class RouteMismatch(RuntimeError):
    """The source search context does not match the requested route/date."""


def location_key(value):
    """Compare search labels, not arbitrary substrings in ticket descriptions."""
    value = value.split(" - ", 1)[0].strip()
    value = re.sub(r"\s*\((?:cũ|[A-Z]{3})\)\s*$", "", value)
    value = unicodedata.normalize("NFKD", value.casefold().replace("đ", "d"))
    value = " ".join("".join(c for c in value if not unicodedata.combining(c)).split())
    return {
        "sai gon": "ho chi minh",
        "tp. ho chi minh": "ho chi minh",
        "tp ho chi minh": "ho chi minh",
        "ga sai gon": "ho chi minh",
    }.get(value, value)


def check_search_context(route, requested_url, departure_date, context):
    """Fail closed on wrong numeric route IDs, direction, place or source date."""
    if location_key(context.get("origin", "")) != location_key(route["origin"]):
        raise RouteMismatch(f"Sai nơi đi trên trang: {context.get('origin')!r}")
    if location_key(context.get("destination", "")) != location_key(
        route["destination"]
    ):
        raise RouteMismatch(f"Sai nơi đến trên trang: {context.get('destination')!r}")
    dates = {departure_date.isoformat(), departure_date.strftime("%d-%m-%Y")}
    if context.get("date") not in dates:
        raise RouteMismatch(f"Sai hoặc thiếu ngày trên trang: {context.get('date')!r}")
    if route["transport_type"] == "bus":
        expected = re.search(r"-(\d+t\d+)\.html$", urlparse(requested_url).path)
        actual = re.search(
            r"-(\d+t\d+)\.html$",
            urlparse(context.get("canonical", "")).path,
        )
        if not expected or not actual or expected[1] != actual[1]:
            raise RouteMismatch(
                f"Mã tuyến canonical khác URL yêu cầu: {context.get('canonical')!r}"
            )


def verify_search_context(driver, route, requested_url, departure_date):
    deadline = time.monotonic() + TICKET_WAIT_TIMEOUT
    while time.monotonic() < deadline:
        check_access(driver)
        context = driver.execute_script("""
            return {
                origin: document.querySelector(
                    '#from_input, input[name="from"]')?.value || '',
                destination: document.querySelector(
                    '#to_input, input[name="to"]')?.value || '',
                date: document.querySelector(
                    '#departure-date, input[name="date"]')?.value || '',
                canonical: document.querySelector('link[rel="canonical"]')?.href || ''
            };
        """)
        if context["origin"] and context["destination"] and context["date"]:
            check_search_context(route, requested_url, departure_date, context)
            return
        time.sleep(0.5)
    raise RouteMismatch("Không đọc đủ nơi đi/nơi đến/ngày từ form tìm kiếm")


def setup_logging():
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(message)s",
        handlers=[
            logging.FileHandler(LOG_FILE, encoding="utf-8"),
            logging.StreamHandler(),
        ],
    )


def valid_vexere_url(value):
    try:
        parsed = urlparse(value)
        host = (parsed.hostname or "").lower()

        return parsed.scheme == "https" and (
            host == "vexere.com" or host.endswith(".vexere.com")
        )
    except ValueError:
        return False


def load_routes(path):
    routes = []
    seen = set()

    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        required = {"origin", "destination", "url"}

        if not required.issubset(reader.fieldnames or []):
            raise ValueError("CSV phải có các cột origin,destination,url.")

        for line_number, row in enumerate(reader, start=2):
            origin = (row.get("origin") or "").strip()
            destination = (row.get("destination") or "").strip()
            url = (row.get("url") or "").strip()
            mode = (row.get("transport_type") or "bus").strip().lower()

            if not origin or not destination:
                raise ValueError(f"CSV dòng {line_number}: thiếu origin/destination.")

            if not valid_vexere_url(url):
                raise ValueError(f"CSV dòng {line_number}: URL Vexere không hợp lệ.")

            if mode not in SELECTORS:
                raise ValueError(
                    f"CSV dòng {line_number}: transport_type={mode!r} "
                    "không được hỗ trợ."
                )

            key = (origin, destination, url, mode)

            if key in seen:
                continue

            seen.add(key)

            routes.append(
                {
                    "origin": origin,
                    "destination": destination,
                    "url": url,
                    "transport_type": mode,
                }
            )

    return routes


def build_vexere_url(base_url, departure_date, transport_type):
    parsed = urlparse(base_url)
    query = parse_qs(parsed.query, keep_blank_values=True)

    for key in list(query):
        if key in {"date", "lt", "lf"} or key.startswith("date["):
            query.pop(key, None)

    if transport_type == "bus":
        query["date"] = [departure_date.strftime("%d-%m-%Y")]
        query["lt"] = ["1"]
    else:
        query["date[depart]"] = [departure_date.strftime("%Y-%m-%d")]

        query.setdefault("passenger[adt]", ["1"])
        query.setdefault("passenger[chd]", ["0"])

        if transport_type == "flight":
            query.setdefault("passenger[inf]", ["0"])
            query.setdefault("fare_class", ["PT"])
        else:
            for name in ("eld", "stu", "uni"):
                query.setdefault(f"passenger[{name}]", ["0"])

    return urlunparse(
        (
            parsed.scheme,
            parsed.netloc,
            parsed.path,
            parsed.params,
            urlencode(query, doseq=True),
            "",
        )
    )


def parse_price(text):
    """Read an explicit amount and currency/unit.

    Examples:
      180.000đ -> 180000
      Từ 1.299K -> 1299000
      1,5 triệu -> 1500000

    Bare numbers, discounts and seat counts are not prices.
    """
    if not isinstance(text, str):
        return None

    match = re.fullmatch(
        r"\s*(?:từ\s+)?"
        r"(\d+(?:[.,]\d+)*)\s*"
        r"(triệu|trieu|nghìn|nghin|k|đ|₫|vnd)\s*",
        text,
        re.IGNORECASE,
    )

    if not match:
        return None

    number, unit = match.groups()
    unit = unit.casefold()

    try:
        if unit in {"đ", "₫", "vnd"}:
            if not re.fullmatch(
                r"\d+|\d{1,3}(?:[.,]\d{3})+",
                number,
            ):
                return None

            value = Decimal(number.replace(".", "").replace(",", ""))
            multiplier = 1
        else:
            if re.fullmatch(
                r"\d{1,3}(?:[.,]\d{3})+",
                number,
            ):
                number = number.replace(".", "").replace(",", "")
            else:
                if number.count(".") + number.count(",") > 1:
                    return None

                number = number.replace(",", ".")

            value = Decimal(number)

            multiplier = 1_000_000 if unit in {"triệu", "trieu"} else 1_000

        result = value * multiplier

        if result <= 0 or result != result.to_integral_value():
            return None

        return int(result)

    except InvalidOperation:
        return None


def parse_duration(text):
    """Read complete duration lines, without adding arrival-day badges.

    + 1 ngày / + 2 ngày are not added to 2h10 or 30h 51p.
    Missing, zero or ambiguous durations remain None.
    """
    if not isinstance(text, str):
        return None

    pattern = re.compile(
        r"^(?:(\d+)\s*(?:ngày|days?)\s*)?"
        r"(?:(\d+)\s*(?:giờ|hours?|h)\s*)?"
        r"(?:(\d+)\s*(?:phút|minutes?|m|p)?\s*)?$",
        re.IGNORECASE,
    )

    values = set()

    for raw_line in text.splitlines():
        line = raw_line.strip()

        if not line or line.startswith("+"):
            continue

        match = pattern.fullmatch(line)

        if not match:
            continue

        days, hours, minutes = match.groups()

        # A day-only line may be an arrival-day indicator.
        # A bare number is not an explicit duration either.
        if hours is None and minutes is None:
            continue

        if not re.search(
            r"ngày|day|giờ|hour|h|phút|minute|m|p",
            line,
            re.IGNORECASE,
        ):
            continue

        total = int(days or 0) * 1440 + int(hours or 0) * 60 + int(minutes or 0)

        if total > 0:
            values.add(total)

    return next(iter(values)) if len(values) == 1 else None


def parse_train_fare(text):
    """Choose the lowest explicit price with its associated seat class."""
    lines = [line.strip() for line in text.splitlines() if line.strip()]

    seat_pattern = (
        r"Ngồi mềm|Ngồi cứng|Giường khoang 4|"
        r"Giường khoang 6|Giường nằm"
    )
    fares = []

    for index, line in enumerate(lines):
        if re.fullmatch(seat_pattern, line, re.IGNORECASE):
            if index + 1 < len(lines):
                price = parse_price(lines[index + 1])

                if price is not None:
                    fares.append((line, price))

            continue

        # Also support a single line: Ngồi mềm Từ 367K
        match = re.fullmatch(
            rf"({seat_pattern})\s+(.+)",
            line,
            re.IGNORECASE,
        )

        if match:
            price = parse_price(match.group(2))

            if price is not None:
                fares.append((match.group(1), price))

    if not fares:
        return "Unknown", None

    return min(fares, key=lambda item: item[1])


def first_price(text):
    """First standalone fare, never a promotional discount sentence."""
    for line in text.splitlines():
        price = parse_price(line.strip())

        if price is not None:
            return price

    return None


def is_time(value):
    return bool(
        isinstance(value, str)
        and re.fullmatch(
            r"(?:[01]?\d|2[0-3]):[0-5]\d",
            value.strip(),
        )
    )


def extract_times(text):
    values = re.findall(
        r"(?<!\d)(?:[01]?\d|2[0-3]):[0-5]\d(?!\d)",
        text,
    )

    return (
        values[0] if values else "",
        values[1] if len(values) > 1 else "",
    )


def element_text(parent, selector):
    elements = parent.find_elements(By.CSS_SELECTOR, selector)

    for element in elements:
        if element.is_displayed():
            value = element.text.strip()

            if value:
                return value

    return ""


def extract_bus_price(card, full):
    for selector in (".fare-sale", ".fareSmall"):
        text = element_text(card, selector)

        if text:
            price = first_price(text)

            if price is not None:
                return price

    return first_price(full)


def create_driver():
    options = Options()
    options.page_load_strategy = "eager"
    options.add_argument("--start-maximized")
    options.add_argument("--disable-notifications")
    options.add_argument("--lang=vi-VN")

    driver = webdriver.Chrome(options=options)
    driver.set_page_load_timeout(60)
    return driver


def check_access(driver):
    body = driver.find_element(By.TAG_NAME, "body").text.casefold()

    signals = (
        "verify you are human",
        "verify that you are human",
        "xác minh bạn là con người",
        "xác minh rằng bạn là con người",
        "captcha",
        "an error occurred while processing your request",
    )

    if any(signal in body for signal in signals):
        raise AccessRestricted(
            "Trang yêu cầu xác minh hoặc từ chối truy cập. "
            "Dừng và giữ kết quả đã thu thập."
        )


def close_popups(driver):
    for xpath in (
        "//button[normalize-space()='Chấp nhận tất cả']",
        "//button[normalize-space()='Đồng ý']",
        "//button[@aria-label='Close']",
    ):
        for button in driver.find_elements(By.XPATH, xpath):
            if button.is_displayed() and button.is_enabled():
                try:
                    button.click()
                    time.sleep(0.3)
                except WebDriverException:
                    continue


def find_cards(driver, mode):
    for selector in SELECTORS[mode]:
        cards = []
        for card in driver.find_elements(
            By.CSS_SELECTOR,
            f"#infinity-scroll {selector}" if mode == "bus" else selector,
        ):
            try:
                text = card.text.strip()
                if card.is_displayed() and len(text) >= 20 and (
                    mode != "bus" or is_time(extract_times(text)[1])
                ):
                    cards.append(card)
            except StaleElementReferenceException:
                continue

        if cards:
            return cards

    return []


def wait_for_cards(driver, mode):
    deadline = time.monotonic() + TICKET_WAIT_TIMEOUT

    while time.monotonic() < deadline:
        check_access(driver)

        cards = find_cards(driver, mode)

        if cards:
            return cards

        time.sleep(1)

    return []


def load_more_bus(driver, limit):
    for _ in range(MAX_LOAD_MORE_CLICKS):
        cards = find_cards(driver, "bus")

        if len(cards) >= limit:
            break

        buttons = driver.find_elements(
            By.XPATH,
            "//button[contains(normalize-space(.), 'Xem thêm chuyến')]"
            " | //a[contains(normalize-space(.), 'Xem thêm chuyến')]",
        )

        button = next(
            (item for item in buttons if item.is_displayed() and item.is_enabled()),
            None,
        )

        if button is None:
            break

        previous_count = len(cards)
        button.click()

        deadline = time.monotonic() + 8

        while time.monotonic() < deadline:
            check_access(driver)

            if len(find_cards(driver, "bus")) > previous_count:
                break

            time.sleep(0.5)

        if len(find_cards(driver, "bus")) <= previous_count:
            break


def airline_name(text):
    for name in (
        "Vietnam Airlines",
        "VietJet Air",
        "Bamboo Airways",
        "Pacific Airlines",
        "Vietravel Airlines",
        "VietJet",
    ):
        if name.casefold() in text.casefold():
            return name

    return "Unknown"


def extract_records(cards, route, route_url, departure_date, limit):
    records = []
    seen_cards = set()
    mode = route["transport_type"]

    for card in cards:
        full = card.text.strip()

        if not full or full in seen_cards:
            continue

        seen_cards.add(full)
        departure_time, arrival_time = extract_times(full)

        if mode == "bus":
            operator_name = element_text(card, ".bus-name") or "Unknown"
            vehicle_type = element_text(card, ".seat-type") or "Unknown"

            departure_time = (
                element_text(
                    card,
                    ".from-to .content.from .hour",
                )
                or departure_time
            )
            arrival_time = (
                element_text(
                    card,
                    ".from-to .content.to .hour",
                )
                or arrival_time
            )

            duration_text = element_text(card, ".duration")

            duration_min = parse_duration(duration_text or full)
            price_vnd = extract_bus_price(card, full)

        elif mode == "train":
            match = re.search(
                r"\b(?:Tàu\s+)?"
                r"(SE\d+|SNT\d+|TN\d+|SPT\d+)\b",
                full,
                re.IGNORECASE,
            )

            operator_name = (
                f"Tàu {match.group(1).upper()}" if match else "Vietnam Railways"
            )

            vehicle_type, price_vnd = parse_train_fare(full)
            duration_min = parse_duration(full)

        else:
            operator_name = airline_name(full)

            match = re.search(
                r"\b((?:VJ|VN|QH|VU|BL)\d+)\b",
                full,
                re.IGNORECASE,
            )

            vehicle_type = match.group(1).upper() if match else "Unknown"
            price_vnd = first_price(full)
            duration_min = parse_duration(full)

        if not is_time(departure_time):
            logger.warning(
                "Bỏ card thiếu giờ đi hợp lệ: %s -> %s",
                route["origin"],
                route["destination"],
            )
            continue

        now = datetime.now(timezone.utc)

        record = {
            "origin": route["origin"],
            "destination": route["destination"],
            "operator_name": operator_name,
            "transport_type": mode,
            "vehicle_type": vehicle_type,
            "departure_time": departure_time,
            "arrival_time": (arrival_time if is_time(arrival_time) else ""),
            "duration_min": duration_min,
            "price_vnd": price_vnd,
            "crawl_date": now.astimezone(VIETNAM_TZ).strftime("%d-%m-%Y"),
            "departure_date": departure_date.strftime("%d-%m-%Y"),
            "collected_at": now.isoformat(),
            "source_card_text": full,
            "route_validation_status": "unverified_requested_route",
            "source": SOURCE,
            "source_url": route_url,
        }

        records.append(record)

        logger.info(
            "%s | %s -> %s | %s | giá=%s | phút=%s",
            mode,
            route["origin"],
            route["destination"],
            operator_name,
            price_vnd,
            duration_min,
        )

        if limit is not None and len(records) >= limit:
            break

    return records


def operator_key(record):
    """Normalize spelling/case only, never infer a carrier from route geography."""
    return " ".join(unicodedata.normalize("NFC", record["operator_name"]).casefold().split())


def sample_per_operator(records, limit):
    """First N distinct source cards per identified name/service, not fare extrema."""
    if limit <= 0:
        raise ValueError("Per-operator limit must be positive")
    counts = Counter()
    seen = set()
    selected = []
    for record in records:
        key = (record["transport_type"], record["origin"], record["destination"],
               record["departure_date"], record["source_card_text"])
        if key in seen:
            continue
        seen.add(key)
        name = operator_key(record)
        if counts[name] < limit:
            selected.append(record)
            counts[name] += 1
    return selected


def capture_click_debug(driver, button, route, error):
    """Record visible UI evidence without clicking, hiding overlays or changing data."""
    try:
        directory = CURRENT_DIR.parents[1] / "artifacts" / "vexere-click-debug"
        directory.mkdir(parents=True, exist_ok=True)
        stem = datetime.now(timezone.utc).strftime("click_%Y%m%dT%H%M%S%fZ")
        report_path = directory / f"{stem}.json"
        screenshot_path = directory / f"{stem}.png"
        details = {"route": route, "error": str(error).split("Stacktrace:")[0][:2000]}
        try:
            details["geometry"] = driver.execute_script("""
                const button = arguments[0];
                const describe = el => el ? {
                    tag: el.tagName, id: el.id,
                    classes: String(el.className || '').slice(0, 400),
                    role: el.getAttribute('role'),
                    text: (el.innerText || '').slice(0, 240)
                } : null;
                const rect = el => {
                    const r = el.getBoundingClientRect();
                    return {left:r.left, top:r.top, right:r.right,
                            bottom:r.bottom, width:r.width, height:r.height};
                };
                const r = button.getClientRects()[0];
                const w = window.innerWidth, h = window.innerHeight;
                let point = null, hit = null;
                if (r && Math.min(w, r.right) > Math.max(0, r.left)
                      && Math.min(h, r.bottom) > Math.max(0, r.top)) {
                    point = {x:Math.floor((Math.max(0,r.left)+Math.min(w,r.right))/2),
                             y:Math.floor((Math.max(0,r.top)+Math.min(h,r.bottom))/2)};
                    hit = document.elementFromPoint(point.x, point.y);
                }
                const ancestors = [];
                for (let el = button.parentElement; el && ancestors.length < 10;
                     el = el.parentElement) {
                    const style = getComputedStyle(el);
                    ancestors.push({element:describe(el), rect:rect(el),
                        overflowY:style.overflowY, position:style.position,
                        scrollTop:el.scrollTop, scrollHeight:el.scrollHeight,
                        clientHeight:el.clientHeight});
                }
                return {viewport:{width:w,height:h}, button:describe(button),
                        buttonRect:rect(button), clippedCenter:point,
                        hitElement:describe(hit),
                        hitInsideButton:!!hit && button.contains(hit), ancestors};
            """, button)
        except WebDriverException as exc:
            details["geometry_error"] = str(exc).split("Stacktrace:")[0][:1000]
        try:
            if driver.save_screenshot(str(screenshot_path)):
                details["screenshot"] = str(screenshot_path)
            else:
                details["screenshot_error"] = "WebDriver returned false"
        except (WebDriverException, OSError) as exc:
            details["screenshot_error"] = str(exc).split("Stacktrace:")[0][:1000]
        with report_path.open("x", encoding="utf-8") as handle:
            json.dump(details, handle, ensure_ascii=False, indent=2)
        logger.warning("Đã lưu chẩn đoán nút tải thêm: %s", report_path)
    except (OSError, WebDriverException) as exc:
        logger.warning("Không lưu được chẩn đoán nút tải thêm: %s", str(exc)[:500])


def position_load_more(driver, button, deadline):
    """Wait for a stable, unobstructed viewport target before a native click."""
    # Explicit instant scrolling avoids inheriting the page's smooth-scroll CSS.
    driver.execute_script(
        "arguments[0].scrollIntoView({behavior: 'instant', block: 'center', inline: 'center'});",
        button,
    )
    settle_deadline = min(deadline, time.monotonic() + 3)
    previous = None
    reason = "load_more_not_in_viewport"
    while time.monotonic() < settle_deadline:
        state = driver.execute_script("""
            const button = arguments[0], r = button.getBoundingClientRect();
            const left = Math.max(0, r.left), right = Math.min(innerWidth, r.right);
            const top = Math.max(0, r.top), bottom = Math.min(innerHeight, r.bottom);
            const visible = right > left && bottom > top;
            const hit = visible ? document.elementFromPoint(
                Math.floor((left+right)/2), Math.floor((top+bottom)/2)) : null;
            return {visible, unobstructed:!!hit && button.contains(hit),
                    rect:[r.left,r.top,r.width,r.height]};
        """, button)
        if state["visible"] and state["unobstructed"]:
            current = state["rect"]
            if previous is not None and all(abs(a - b) <= 1 for a, b in zip(previous, current)):
                return "ready"
            previous = current
            reason = "load_more_layout_unstable"
        else:
            previous = None
            reason = "load_more_occluded" if state["visible"] else "load_more_not_in_viewport"
        time.sleep(min(0.2, max(0, settle_deadline - time.monotonic())))
    return "scan_timeout" if time.monotonic() >= deadline else reason


def click_more_bus(driver, route, url, departure_date, deadline):
    """Retry a normal visible-control click; never force a click through an overlay."""
    last_failure = "no_control"
    debug_captured = False
    for attempt in range(3):
        if time.monotonic() >= deadline:
            return "scan_timeout"
        check_access(driver)
        verify_search_context(driver, route, url, departure_date)
        try:
            # Reacquire after scrolling/re-rendering instead of reusing a stale node.
            buttons = driver.find_elements(
                By.XPATH,
                "//button[contains(normalize-space(.), 'Xem thêm chuyến')]"
                " | //a[contains(normalize-space(.), 'Xem thêm chuyến')]",
            )
            button = next((item for item in buttons
                           if item.is_displayed() and item.is_enabled()), None)
            if button is None:
                return last_failure
            position = position_load_more(driver, button, deadline)
            if position == "scan_timeout":
                return "scan_timeout"
            check_access(driver)
            verify_search_context(driver, route, url, departure_date)
            if position == "ready":
                button.click()
                return "clicked"
            last_failure = position
            if not debug_captured:
                capture_click_debug(driver, button, route, position)
                debug_captured = True
        except ElementClickInterceptedException as exc:
            last_failure = "load_more_click_intercepted"
            if not debug_captured:
                capture_click_debug(driver, button, route, exc)
                debug_captured = True
        except StaleElementReferenceException:
            last_failure = "load_more_control_unstable"
        logger.warning("Nút tải thêm chưa bấm được (%s/3): %s", attempt + 1, last_failure)
    return last_failure


def collect_operator_sample(driver, route, url, departure_date, *, per_operator,
                            max_rounds, scan_timeout, on_progress, report):
    """Scan progressively with honest bounds; never assert all source results read."""
    started = time.monotonic()
    deadline = started + scan_timeout
    seen_texts = set()
    observed = []
    stagnant = 0
    reason = "load_round_limit"
    report["scan_rounds"] = 0
    try:
        for round_index in range(max_rounds):
            if round_index > 0 and time.monotonic() >= deadline:
                reason = "scan_timeout"
                break
            check_access(driver)
            verify_search_context(driver, route, url, departure_date)
            fresh_texts = set()
            fresh_records = []
            for card in find_cards(driver, route["transport_type"]):
                try:
                    text = card.text.strip()
                    if not text or text in seen_texts or text in fresh_texts:
                        continue
                    fresh_records.extend(extract_records([card], route, url, departure_date, None))
                    fresh_texts.add(text)
                except StaleElementReferenceException:
                    continue
            # Do not checkpoint cards if the source changed the requested route.
            verify_search_context(driver, route, url, departure_date)
            seen_texts.update(fresh_texts)
            observed.extend(fresh_records)
            sample = sample_per_operator(observed, per_operator)
            if fresh_records and on_progress is not None:
                on_progress(sample)
            report["scan_rounds"] = round_index + 1
            stagnant = 0 if fresh_texts else stagnant + 1
            logger.info("Quét lượt %s: %s card mới, %s tên hãng/dịch vụ, giữ %s bản ghi",
                        round_index + 1, len(fresh_texts), len({operator_key(row) for row in observed
                        if operator_key(row) not in {"", "unknown"}}), len(sample))
            if stagnant >= 3:
                reason = "no_new_visible_cards_not_proven_complete"
                break
            if time.monotonic() >= deadline:
                reason = "scan_timeout"
                break

            # Only the previously supported bus control is clicked; other modes
            # use normal scrolling, not guessed endpoints or hidden APIs.
            click_status = "no_control"
            if route["transport_type"] == "bus":
                click_status = click_more_bus(driver, route, url, departure_date, deadline)
            if click_status not in {"no_control", "clicked"}:
                reason = click_status
                break
            if click_status == "no_control":
                driver.execute_script("window.scrollBy(0, Math.max(400, window.innerHeight * 0.8));")
            wait_until = min(deadline, time.monotonic() + 4)
            while time.monotonic() < wait_until:
                check_access(driver)
                new_visible = False
                for card in find_cards(driver, route["transport_type"]):
                    try:
                        if card.text.strip() not in seen_texts:
                            new_visible = True
                            break
                    except StaleElementReferenceException:
                        continue
                if new_visible:
                    break
                time.sleep(0.5)
            time.sleep(0.5)
    except AccessRestricted:
        reason = "access_restricted"
        raise
    except RouteMismatch:
        reason = "route_context_mismatch"
        raise
    except KeyboardInterrupt:
        reason = "interrupted"
        raise
    except WebDriverException:
        reason = "browser_error"
        raise
    finally:
        sample = sample_per_operator(observed, per_operator)
        known = {operator_key(row) for row in observed if operator_key(row) not in {"", "unknown"}}
        report.update({
            "stop_reason": reason, "coverage_complete": False,
            "scan_seconds": round(time.monotonic() - started, 2),
            "unique_card_texts_seen": len(seen_texts),
            "parsed_records_seen": len(observed), "retained_records": len(sample),
            "observed_named_operators_or_services": len(known),
            "unknown_operator_records_seen": sum(operator_key(row) in {"", "unknown"} for row in observed),
            "records_per_operator_or_service": dict(Counter(row["operator_name"] for row in sample)),
            "sampling_policy": "first_unique_cards_per_name_in_source_order_not_price_or_duration_extrema",
            "operator_unit": "train_service_identifier" if route["transport_type"] == "train" else "source_operator_name",
        })
    return sample


def crawl_route(driver, route, departure_date, limit, *, per_operator=None,
                max_rounds=20, scan_timeout=120, on_progress=None, report=None):
    url = build_vexere_url(
        route["url"],
        departure_date,
        route["transport_type"],
    )

    logger.info(
        "Tuyến yêu cầu: %s -> %s [%s]",
        route["origin"],
        route["destination"],
        route["transport_type"],
    )

    driver.get(url)
    check_access(driver)
    close_popups(driver)
    verify_search_context(driver, route, url, departure_date)

    cards = wait_for_cards(driver, route["transport_type"])

    if not cards:
        logger.warning(
            "Không thấy card hợp lệ; không tự đổi tuyến: %s",
            url,
        )
        if report is not None:
            report.update(stop_reason="no_valid_visible_cards", coverage_complete=False, retained_records=0)
        return []

    if per_operator is not None:
        return collect_operator_sample(
            driver, route, url, departure_date, per_operator=per_operator,
            max_rounds=max_rounds, scan_timeout=scan_timeout,
            on_progress=on_progress, report=report if report is not None else {},
        )

    if route["transport_type"] == "bus":
        load_more_bus(driver, limit)
        cards = find_cards(driver, "bus")

    verify_search_context(driver, route, url, departure_date)

    return extract_records(
        cards,
        route,
        url,
        departure_date,
        limit,
    )


def save_json(records, output, expected_sha256=None):
    """Atomically update output, refusing changed continuation inputs."""
    temporary = output.with_suffix(".json.tmp")

    with temporary.open("x", encoding="utf-8") as handle:
        json.dump(
            records,
            handle,
            ensure_ascii=False,
            indent=2,
            allow_nan=False,
        )
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())

    if expected_sha256 is not None:
        actual = hashlib.sha256(output.read_bytes()).hexdigest()
        if actual != expected_sha256:
            raise ValueError("Output changed outside this run; refusing to overwrite it")
    written_hash = hashlib.sha256(temporary.read_bytes()).hexdigest()
    os.replace(temporary, output)
    return written_hash


def load_resume_records(path, departure_date):
    """Read and validate an old raw array without changing its content."""
    raw = path.read_bytes()
    records = json.loads(raw.decode("utf-8-sig"))
    if not isinstance(records, list):
        raise ValueError("Continuation file must contain a JSON array")
    expected_date = departure_date.strftime("%d-%m-%Y")
    for index, record in enumerate(records):
        if not isinstance(record, dict) or record.get("source") != "vexere":
            raise ValueError(f"Invalid Vexere record at index {index}")
        if record.get("departure_date") != expected_date:
            raise ValueError(f"Departure date mismatch at record {index}; refusing mixed dates")
        for field in ("origin", "destination", "transport_type", "operator_name", "source_card_text"):
            if not isinstance(record.get(field), str) or not record[field].strip():
                raise ValueError(f"Missing {field} at record {index}")
    return records, raw


def merge_route_records(existing, incoming, per_operator=None, route_limit=None):
    """Keep old observations intact; append only new cards within route quotas."""
    def route_key(row):
        return (row["transport_type"], row["origin"], row["destination"], row["departure_date"])

    selected = list(existing)
    seen = {route_key(row) + (row["source_card_text"],) for row in existing}
    operators = Counter(route_key(row) + (operator_key(row),) for row in existing)
    route_counts = Counter(route_key(row) for row in existing)
    for row in incoming:
        route = route_key(row)
        key = route + (row["source_card_text"],)
        name = route + (operator_key(row),)
        if key in seen:
            continue
        if per_operator is not None and operators[name] >= per_operator:
            continue
        if route_limit is not None and route_counts[route] >= route_limit:
            continue
        selected.append(row)
        seen.add(key)
        operators[name] += 1
        route_counts[route] += 1
    return selected


def routes_from_position(routes, start_route):
    """Select a one-based position in the loaded CSV before optional filtering."""
    if start_route < 1 or start_route > len(routes):
        raise ValueError(f"--start-route must be between 1 and {len(routes)}")
    return routes[start_route - 1:]


def main():
    parser = argparse.ArgumentParser(
        description="Vexere: thu thập chuyến ngày mai hoặc ngày chỉ định để chạy tiếp."
    )
    parser.add_argument(
        "--execute-crawl",
        action="store_true",
        help="Cho phép mở Chrome và thu thập dữ liệu.",
    )
    parser.add_argument("--limit-routes", type=int)
    parser.add_argument("--start-route", type=int, default=1,
                        help="Vị trí tuyến bắt đầu trong CSV (từ 1), trước các bộ lọc.")
    parser.add_argument("--departure-date", type=date.fromisoformat,
                        help="Ngày YYYY-MM-DD; chỉ định để tiếp tục đúng ngày của lô trước.")
    parser.add_argument("--resume-output", type=Path,
                        help="Nối vào file raw cũ; yêu cầu --departure-date, tự sao lưu trước khi ghi.")
    parser.add_argument("--destination", action="append", default=[])
    parser.add_argument("--transport-type", choices=tuple(SELECTORS))
    sampling = parser.add_mutually_exclusive_group()
    sampling.add_argument("--max-records-per-route", type=int,
                          help="Chế độ cũ: giới hạn tổng bản ghi mỗi tuyến.")
    sampling.add_argument("--max-records-per-operator", type=int,
                          help="Giữ tối đa N bản ghi mỗi tên hãng/dịch vụ; mặc định 5.")
    parser.add_argument("--max-load-rounds", type=int, default=20)
    parser.add_argument("--scan-timeout", type=int, default=120,
                        help="Giới hạn giây cho bước quét sau khi mở và xác minh trang.")

    args = parser.parse_args()

    if args.limit_routes is not None and args.limit_routes <= 0:
        parser.error("--limit-routes phải lớn hơn 0.")

    if args.max_records_per_route is not None and args.max_records_per_route <= 0:
        parser.error("--max-records-per-route phải lớn hơn 0.")
    if args.max_records_per_operator is not None and args.max_records_per_operator <= 0:
        parser.error("--max-records-per-operator phải lớn hơn 0.")
    if args.max_load_rounds <= 0 or args.scan_timeout <= 0:
        parser.error("--max-load-rounds và --scan-timeout phải lớn hơn 0.")
    per_operator = None if args.max_records_per_route is not None else (args.max_records_per_operator or 5)

    departure_date = args.departure_date or (datetime.now(VIETNAM_TZ) + timedelta(days=1)).date()
    resume_records, resume_bytes, resume_path = [], None, None
    if args.resume_output is not None:
        if args.departure_date is None:
            parser.error("--resume-output yêu cầu --departure-date để tránh trộn ngày")
        try:
            resume_path = args.resume_output.resolve(strict=True)
            if (resume_path.parent != OUTPUT_DIR.resolve()
                    or not resume_path.name.startswith("vexere_transport_depart_")
                    or resume_path.suffix != ".json"):
                raise ValueError("Only an existing Vexere raw output file can be continued")
            resume_records, resume_bytes = load_resume_records(resume_path, departure_date)
        except (OSError, ValueError) as exc:
            parser.error(str(exc))

    routes = load_routes(ROUTE_FILE)
    try:
        routes = routes_from_position(routes, args.start_route)
    except ValueError as exc:
        parser.error(str(exc))

    if args.destination:
        destinations = {location_key(name) for name in args.destination}
        routes = [r for r in routes if location_key(r["destination"]) in destinations]
    if args.transport_type:
        routes = [r for r in routes if r["transport_type"] == args.transport_type]

    if args.limit_routes is not None:
        routes = routes[: args.limit_routes]

    if not args.execute_crawl:
        print(
            json.dumps(
                {
                    "mode": "PLAN",
                    "departure_date": departure_date.isoformat(),
                    "route_count": len(routes),
                    "start_route_in_csv": args.start_route,
                    "resume_output": str(resume_path) if resume_path else None,
                    "existing_records": len(resume_records),
                    "max_records_per_route": args.max_records_per_route,
                    "max_records_per_operator": per_operator,
                    "max_load_rounds": args.max_load_rounds,
                    "scan_timeout_seconds": args.scan_timeout,
                    "routes": routes,
                    "coverage_complete": False,
                    "writes_authorized": False,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return

    setup_logging()
    logger.info("Bắt đầu từ vị trí %s trong CSV; ngày khởi hành %s; %s tuyến được chọn",
                args.start_route, departure_date.isoformat(), len(routes))

    if not routes:
        logger.warning("CSV không có tuyến.")
        return

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    output = resume_path or OUTPUT_DIR / (
        f"vexere_transport_depart_"
        f"{departure_date:%d-%m-%Y}_"
        f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}.json"
    )

    backup = None
    if resume_path is not None:
        backup_dir = CURRENT_DIR.parents[1] / "artifacts" / "vexere-resume-backups"
        backup_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        backup = backup_dir / f"{output.stem}.before_{stamp}.bak"
        with backup.open("xb") as handle:
            handle.write(resume_bytes)
            handle.flush()
            os.fsync(handle.fileno())
        logger.info("Đã sao lưu %s bản ghi cũ: %s", len(resume_records), backup)
    else:
        # Refuse to overwrite another run's file.
        with output.open("x", encoding="utf-8") as handle:
            handle.write("[]\n")

    output_hash = hashlib.sha256(resume_bytes).hexdigest() if resume_bytes is not None else None

    def persist():
        nonlocal output_hash
        if resume_path is not None and len(records) == len(resume_records):
            return
        output_hash = save_json(records, output, expected_sha256=output_hash)

    driver = None
    records = list(resume_records)
    card_destinations = {}
    for record in records:
        card_destinations.setdefault((record["transport_type"], record["source_card_text"]), set()).add(record["destination"])
    route_reports = []

    try:
        driver = create_driver()

        for index, route in enumerate(routes, start=1):
            logger.info("Tuyến %s/%s", index, len(routes))
            route_started = time.monotonic()
            route_report = {**route, "stop_reason": "starting", "coverage_complete": False}
            route_reports.append(route_report)
            route_base = list(records)

            def checkpoint(sample):
                records[:] = merge_route_records(route_base, sample, per_operator, args.max_records_per_route)
                persist()

            try:
                batch = crawl_route(
                    driver,
                    route,
                    departure_date,
                    args.max_records_per_route,
                    per_operator=per_operator,
                    max_rounds=args.max_load_rounds,
                    scan_timeout=args.scan_timeout,
                    on_progress=checkpoint,
                    report=route_report,
                )

                for record in batch:
                    key = (
                        record["transport_type"],
                        record["source_card_text"],
                    )
                    previous = card_destinations.setdefault(
                        key,
                        set(),
                    )

                    if previous and record["destination"] not in previous:
                        logger.warning(
                            "Cùng card xuất hiện dưới nhiều đích tìm kiếm: "
                            "%s và %s. Chưa xác minh tuyến.",
                            sorted(previous),
                            record["destination"],
                        )

                    previous.add(record["destination"])

                records[:] = merge_route_records(route_base, batch, per_operator, args.max_records_per_route)
                route_report.setdefault("retained_records", len(batch))
                if route_report["stop_reason"] == "starting":
                    route_report["stop_reason"] = "legacy_record_limit_mode"
                persist()

            except AccessRestricted as exc:
                route_report["stop_reason"] = "access_restricted"
                logger.warning("%s", exc)
                break

            except RouteMismatch as exc:
                route_report["stop_reason"] = "route_context_mismatch"
                logger.warning(
                    "Bỏ tuyến %s -> %s; không ghi vé sai tuyến: %s",
                    route["origin"],
                    route["destination"],
                    exc,
                )

            except TimeoutException:
                route_report["stop_reason"] = "page_timeout"
                logger.warning(
                    "Trang tải quá hạn; bỏ qua tuyến %s -> %s.",
                    route["origin"],
                    route["destination"],
                )

            except (InvalidSessionIdException, WebDriverException):
                route_report["stop_reason"] = "browser_error"
                logger.exception(
                    "Lỗi phiên Chrome; dừng, không tự bỏ tuyến rồi chạy tiếp."
                )
                break

            except KeyboardInterrupt:
                route_report["stop_reason"] = "interrupted"
                raise

            finally:
                route_report["appended_records"] = len(records) - len(route_base)
                route_report["elapsed_seconds"] = round(time.monotonic() - route_started, 2)
                logger.info("Báo cáo tuyến: %s", json.dumps(route_report, ensure_ascii=False))

            if index < len(routes):
                time.sleep(ROUTE_DELAY)

    except KeyboardInterrupt:
        logger.warning("Đã dừng theo yêu cầu. Giữ kết quả các tuyến đã hoàn tất.")

    finally:
        if driver is not None:
            try:
                driver.quit()
            except WebDriverException:
                pass

        persist()

        logger.info(
            "Đã lưu %s bản ghi: %s",
            len(records),
            output,
        )
        print(json.dumps({
            "output": str(output), "record_count": len(records),
            "initial_record_count": len(resume_records),
            "appended_record_count": len(records) - len(resume_records),
            "backup": str(backup) if backup else None,
            "route_reports": route_reports,
            "coverage_complete": False,
            "note": "Only source-visible results; per-name sampling does not establish price/time extrema or all market operators.",
        }, ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()
