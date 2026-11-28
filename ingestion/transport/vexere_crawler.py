"""Collect Vexere observations for tomorrow.

Default: PLAN only.
Run collection explicitly with --execute-crawl.

Origin/destination are requested search locations, not verified ticket geography.
Raw card text is preserved for subsequent route verification.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import re
import time
import unicodedata
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

from selenium import webdriver
from selenium.common.exceptions import (
    InvalidSessionIdException,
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
        cards = [
            card
            for card in driver.find_elements(
                By.CSS_SELECTOR,
                f"#infinity-scroll {selector}" if mode == "bus" else selector,
            )
            if card.is_displayed()
            and len(card.text.strip()) >= 20
            and (mode != "bus" or is_time(extract_times(card.text)[1]))
        ]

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

        if len(records) >= limit:
            break

    return records


def crawl_route(driver, route, departure_date, limit):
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
        return []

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


def save_json(records, output):
    """Atomically update only this run's output file."""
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

    os.replace(temporary, output)


def main():
    parser = argparse.ArgumentParser(
        description="Vexere: chỉ thu thập chuyến cho ngày mai."
    )
    parser.add_argument(
        "--execute-crawl",
        action="store_true",
        help="Cho phép mở Chrome và thu thập dữ liệu.",
    )
    parser.add_argument("--limit-routes", type=int)
    parser.add_argument("--destination", action="append", default=[])
    parser.add_argument("--transport-type", choices=tuple(SELECTORS))
    parser.add_argument("--max-records-per-route", type=int, default=10)

    args = parser.parse_args()

    if args.limit_routes is not None and args.limit_routes <= 0:
        parser.error("--limit-routes phải lớn hơn 0.")

    if args.max_records_per_route <= 0:
        parser.error("--max-records-per-route phải lớn hơn 0.")

    departure_date = (datetime.now(VIETNAM_TZ) + timedelta(days=1)).date()

    routes = load_routes(ROUTE_FILE)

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
                    "max_records_per_route": args.max_records_per_route,
                    "writes_authorized": False,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return

    setup_logging()

    if not routes:
        logger.warning("CSV không có tuyến.")
        return

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    output = OUTPUT_DIR / (
        f"vexere_transport_depart_"
        f"{departure_date:%d-%m-%Y}_"
        f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}.json"
    )

    # Refuse to overwrite another run's file.
    with output.open("x", encoding="utf-8") as handle:
        handle.write("[]\n")

    driver = None
    records = []
    card_destinations = {}

    try:
        driver = create_driver()

        for index, route in enumerate(routes, start=1):
            logger.info("Tuyến %s/%s", index, len(routes))

            try:
                batch = crawl_route(
                    driver,
                    route,
                    departure_date,
                    args.max_records_per_route,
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

                records.extend(batch)
                save_json(records, output)

            except AccessRestricted as exc:
                logger.warning("%s", exc)
                break

            except RouteMismatch as exc:
                logger.warning(
                    "Bỏ tuyến %s -> %s; không ghi vé sai tuyến: %s",
                    route["origin"],
                    route["destination"],
                    exc,
                )

            except TimeoutException:
                logger.warning(
                    "Trang tải quá hạn; bỏ qua tuyến %s -> %s.",
                    route["origin"],
                    route["destination"],
                )

            except (InvalidSessionIdException, WebDriverException):
                logger.exception(
                    "Lỗi phiên Chrome; dừng, không tự bỏ tuyến rồi chạy tiếp."
                )
                break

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

        save_json(records, output)

        logger.info(
            "Đã lưu %s bản ghi: %s",
            len(records),
            output,
        )


if __name__ == "__main__":
    main()
