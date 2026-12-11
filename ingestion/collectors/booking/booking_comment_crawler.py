"""Collect Booking.com listings, gallery photos and guest reviews to local JSON."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import logging
import os
import re
import sys
import tempfile
import unicodedata
from collections.abc import AsyncIterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, unquote, urljoin, urlsplit
from zoneinfo import ZoneInfo

from ingestion.schemas.booking_raw_schema import (
    BookingCommentRecord,
    BookingImage,
    BookingReview,
    BookingStay,
)
from travel_intelligence.ingestion.google_trends import load_provinces

if TYPE_CHECKING:
    from playwright.async_api import Locator, Page

ROOT = Path(__file__).resolve().parents[3]
RAW_DIR = ROOT / "data/raw/booking"
PROVINCE_DIR = RAW_DIR / "by_province"
DEFAULT_PROVINCES = ROOT / "configs/geography/province_aliases.yaml"
DEFAULT_SEARCH_URL = (
    "https://www.booking.com/searchresults.vi.html?ss=Ho+Chi+Minh+City"
    "&ssne=Ho+Chi+Minh+City&ssne_untouched=Ho+Chi+Minh+City"
    "&label=mkt123sc-fc637dfe-71d1-42b3-9910-bd6d285a8c68&aid=304142&lang=vi"
    "&sb=1&src_elem=sb&src=searchresults&dest_id=-3730078&dest_type=city"
    "&checkin=2026-12-19&checkout=2026-12-20&group_adults=2&no_rooms=1"
    "&group_children=0&efdco=1&soz=1&lang_changed=1"
)
SEARCH_BOX = '[data-testid="searchbox-layout-wide"]'
LOCATION = 'input[name="ss"], [data-testid="destination-container"] input'
SUGGESTION = (
    '[data-testid^="autocomplete-result-"], #autocomplete-results li, '
    '#autocomplete-results [role="option"]'
)
REGION_CARD = '[data-testid="card"]:has(a[data-testid="titleLink"])'
CARD = f'[data-testid="property-card"], {REGION_CARD}'
TITLE_LINK = 'a:is([data-testid="title-link"], [data-testid="titleLink"])'
VIEW_ALL = re.compile(r"^xem tất cả\s+\d[\d.,\s]*\s+khách sạn\b", re.I)
LOAD_MORE = re.compile(
    r"^(?:(?:xem|hiển thị|tải) thêm(?: (?:\d[\d.,]* )?(?:chỗ nghỉ|khách sạn|kết quả))?"
    r"|(?:show|load) more(?: (?:\d[\d.,]* )?(?:properties|hotels|results))?)$",
    re.I,
)
GALLERY = (
    '[data-testid="property-gallery"]',
    '[data-testid="gallery"]',
    '[data-capla-component-boundary*="PropertyGallery"]',
    ".f6e3a11b0d.ae5dbab14d.e95943ce9b.db48780985.f65059a889.d574f3da1f",
)
REVIEW_LINK = (
    'a[href="#blockdisplay4"][rel="reviews"], '
    '[data-testid="review-score-right-component"], '
    '[data-testid="reviews-tab-trigger"]'
)
REVIEW = '[data-testid="review"]'
NEXT = re.compile(r"^(trang kế tiếp|trang tiếp theo|tiếp theo|next(?: page)?)$", re.I)
MAX_PROPERTIES = 15
MAX_IMAGES = 3
MAX_REVIEWS = 10
PROVINCE_SEARCH_ATTEMPTS = 4
SUGGESTION_WAIT_SECONDS = 20
logger = logging.getLogger(__name__)


def booking_url(url: str) -> bool:
    parsed = urlsplit(url)
    return parsed.scheme == "https" and parsed.netloc in (
        "www.booking.com",
        "booking.com",
    )


def property_url(url: str) -> str:
    path = urlsplit(url).path.rstrip("/")
    if not booking_url(url) or not path.startswith("/hotel/"):
        return ""
    path = re.sub(r"\.[a-z]{2}(?:-[a-z]{2})?\.html$", ".html", path, flags=re.I)
    return f"https://www.booking.com{path}"


def province_slug(province_id: str) -> str:
    name = province_id.rsplit(":", 1)[-1].casefold().replace("đ", "d")
    text = unicodedata.normalize("NFKD", name)
    text = "".join(char for char in text if not unicodedata.combining(char))
    slug = "-".join(re.findall(r"[a-z0-9]+", text))
    if not slug:
        raise ValueError(f"Không tạo được tên thư mục từ mã tỉnh {province_id!r}")
    return slug


def search_stay(url: str) -> BookingStay:
    if not booking_url(url):
        raise ValueError("URL tìm kiếm phải thuộc Booking.com và dùng HTTPS")
    query = parse_qs(urlsplit(url).query)
    try:
        stay = BookingStay(
            **{key: query[key][0] for key in ("checkin", "checkout", "group_adults")},
            no_rooms=query.get("no_rooms", [1])[0],
            group_children=query.get("group_children", [0])[0],
            children_ages=query.get("age", []),
        )
    except KeyError as exc:
        raise ValueError(f"URL tìm kiếm thiếu tham số {exc.args[0]}") from exc
    if stay.checkin >= stay.checkout:
        raise ValueError("Ngày trả phòng phải sau ngày nhận phòng")
    return stay


def vnd_amount(text: str) -> int | None:
    text = re.sub(r"^giá từ\s+", "", text, flags=re.I)
    amount = r"(\d{1,3}(?:[., ]\d{3})+|\d+)"
    match = re.fullmatch(rf"(?:VND|₫|đ)\s*{amount}", text, re.I)
    if not match:
        match = re.fullmatch(rf"{amount}\s*(?:VND|₫|đ)", text, re.I)
    return int(re.sub(r"\D", "", match[1])) if match else None


def review_score(text: str) -> float | None:
    match = re.search(r"(?<![\d.,])(10|[1-9])(?:([.,]\d+))?(?![\d.,])", text)
    if not match:
        return None
    score = float(match[0].replace(",", "."))
    return score if score <= 10 else None


def url_destination(url: str) -> str:
    if not booking_url(url):
        return ""
    parsed = urlsplit(url)
    destination = re.fullmatch(
        r"/(?:region|city)/vn/([^/]+?)(?:\.[a-z]{2}(?:-[a-z]{2})?)?\.html/?",
        unquote(parsed.path),
        flags=re.I,
    )
    if destination:
        return destination[1]
    if re.fullmatch(
        r"/searchresults(?:\.[a-z]{2}(?:-[a-z]{2})?)?\.html/?", parsed.path
    ):
        return parse_qs(parsed.query).get("ss", [""])[0]
    return ""


def normalize_destination(name: str) -> str:
    text = unicodedata.normalize("NFKD", name.casefold().replace("đ", "d"))
    text = "".join(letter for letter in text if not unicodedata.combining(letter))
    text = " ".join(re.findall(r"[a-z0-9]+", text))
    text = re.sub(r"^(thanh pho|tp|tinh) ", "", text)
    text = re.sub(r" (viet nam|vietnam)$", "", text)
    text = re.sub(r" (province|city)$", "", text)
    return re.sub(r"[^a-z0-9]", "", text)


async def submit_province_search(page: Page, name: str) -> bool:
    from playwright.async_api import TimeoutError as PlaywrightTimeoutError
    from playwright.async_api import expect

    box = page.locator(SEARCH_BOX)
    destination = box.locator(LOCATION).first
    clear = box.get_by_role("button", name="Xóa", exact=True).filter(visible=True).first
    if await clear.is_visible():
        await clear.click()
        await asyncio.sleep(2)
    await destination.fill("")
    try:
        await expect(destination).to_have_value("", timeout=5000)
    except AssertionError as exc:
        raise RuntimeError(
            "Không thể làm trống ô điểm đến trước khi nhập tỉnh"
        ) from exc
    await destination.press_sequentially(name, delay=1000)

    suggestion = (
        page.locator(SUGGESTION)
        .or_(box.get_by_role("option"))
        .filter(visible=True)
        .first
    )
    try:
        await suggestion.wait_for(timeout=SUGGESTION_WAIT_SECONDS * 1000)
    except PlaywrightTimeoutError:
        return False
    await suggestion.click()

    submit = box.locator('button[type="submit"]').filter(
        has_text=re.compile(r"^\s*(tìm|tìm kiếm|search)\s*$", re.I),
    )
    async with page.expect_navigation(wait_until="domcontentloaded") as navigation:
        await submit.click()
    response = await navigation.value
    if response is not None and not response.ok:
        raise RuntimeError(f"Tìm kiếm trả về HTTP {response.status}")
    return True


async def search_province(page: Page, name: str, search_url: str) -> None:
    expected = normalize_destination(name)
    if not expected:
        raise ValueError(f"Tên điểm đến không hợp lệ: {name}")
    destination_input = page.locator(SEARCH_BOX).locator(LOCATION).first
    for attempt in range(1, PROVINCE_SEARCH_ATTEMPTS + 1):
        if not await destination_input.is_visible():
            await page.goto(search_url, wait_until="domcontentloaded")
        if await submit_province_search(page, name):
            actual = url_destination(page.url)
            if normalize_destination(actual) == expected:
                return
            reason = f"URL kết quả chưa khớp ({actual or 'không có tên tỉnh'})"
        else:
            reason = (
                f"Booking.com chưa hiển thị gợi ý sau {SUGGESTION_WAIT_SECONDS} giây"
            )
        if attempt < PROVINCE_SEARCH_ATTEMPTS:
            logger.warning("%s: %s, đang nhập lại tỉnh", name, reason)
    raise RuntimeError(
        f"Không tìm được tỉnh sau {PROVINCE_SEARCH_ATTEMPTS} lượt thử. {reason}"
    )


async def listing_cards(page: Page) -> list[dict]:
    return (
        await page.locator(CARD)
        .filter(visible=True)
        .evaluate_all(
            r"""(cards, titleLink) => cards.map(card => {
            const link = card.querySelector(titleLink);
            const title = link?.querySelector('[data-testid="title"]');
            const score = card.querySelector('[data-testid="review-score"]');
            const standardPrice = card.querySelector(
                '[data-testid="price-and-discounted-price"]');
            const text = el => el?.textContent?.trim() || '';
            const regionPrice = card.querySelector('[data-testid="price"]');
            const currency = /^(VND|₫|đ)\s*\d|\d\s*(VND|₫|đ)$/i;
            const amount = Array.from(regionPrice?.querySelectorAll('span') || [])
                .map(text).find(value => currency.test(value));
            const fromPrice = /^giá từ\s/i.test(regionPrice?.innerText.trim() || '');
            return {
                url: link?.href || '',
                name: text(title?.querySelector('h3') || title),
                price: text(standardPrice) || (amount && fromPrice ? `Giá từ ${amount}`
                    : amount || ''),
                score: text(score?.querySelector('[aria-hidden="true"]')
                    || card.querySelector('.f63b14ab7a.dff2e52086[aria-hidden="true"]'))
                    || score?.innerText.split('\n')[0] || '',
            };
        })""",
            TITLE_LINK,
        )
    )


def next_button(scope: Page | Locator) -> Locator:
    selectors = scope.locator(
        '[data-testid="pagination-next"], [rel="next"]:is(a,button)'
    )
    return (
        selectors.or_(scope.get_by_role("button", name=NEXT)).filter(visible=True).first
    )


async def province_listings(page: Page, existing_urls: set[str]) -> AsyncIterator[dict]:
    from playwright.async_api import Error as PlaywrightError

    empty = page.locator(
        '[data-testid="no-results"], [data-testid="no-results-message"]',
    ).or_(
        page.get_by_text(
            re.compile(r"không tìm thấy chỗ nghỉ|no properties found", re.I)
        )
    )
    listings = page.locator(CARD).or_(empty).filter(visible=True)
    view_all = (
        page.get_by_role("link", name=VIEW_ALL)
        .and_(page.locator('a[href*="/searchresults"]'))
        .filter(visible=True)
        .first
    )
    await listings.or_(view_all).first.wait_for()
    seen = existing_urls.copy()
    pages: set[tuple[str, tuple[str, ...]]] = set()
    followed_view_all = False
    while True:
        cards = await listing_cards(page)
        paths = tuple(property_url(card["url"]) for card in cards)
        page_key = (page.url, paths)
        if page_key in pages:
            break
        pages.add(page_key)
        for path, card in zip(paths, cards, strict=True):
            if path and path not in seen and card["name"]:
                seen.add(path)
                yield card

        if not followed_view_all and await view_all.count():
            href = await view_all.get_attribute("href")
            target = urljoin(page.url, href) if href else ""
            if booking_url(target) and target != page.url:
                followed_view_all = True
                try:
                    async with page.expect_navigation(
                        wait_until="domcontentloaded"
                    ) as navigation:
                        await view_all.click()
                    response = await navigation.value
                    if response is not None and not response.ok:
                        logger.warning("Không mở được danh sách đầy đủ của tỉnh")
                        break
                    await listings.first.wait_for()
                except PlaywrightError as exc:
                    logger.warning(
                        "Không đọc được danh sách đầy đủ (%s)", type(exc).__name__
                    )
                    break
                continue

        more = (
            page.get_by_role("button", name=LOAD_MORE)
            .or_(page.get_by_role("link", name=LOAD_MORE))
            .and_(page.locator(f":not(:is({CARD}) *)"))
            .filter(visible=True)
            .first
        )
        load_more = await more.count() > 0 and await more.is_enabled()
        control = more if load_more else next_button(page)
        if not await control.count() or not await control.is_enabled():
            break
        listing_paths = [urlsplit(card["url"]).path for card in cards]
        try:
            await control.click()
            await page.wait_for_function(
                """({card, link, paths}) => [...document.querySelectorAll(card)]
                    .filter(el => el.getClientRects().length)
                    .map(el => el.querySelector(link)).filter(Boolean)
                    .some(el => el.pathname && !paths.includes(el.pathname))""",
                arg={"card": CARD, "link": TITLE_LINK, "paths": listing_paths},
            )
        except PlaywrightError as exc:
            if not load_more:
                raise
            logger.warning(
                "Không đọc được chỗ nghỉ mới sau khi bấm Xem thêm (%s)",
                type(exc).__name__,
            )
            break


async def read_address(page: Page) -> str:
    return await page.evaluate(
        """() => {
            const box = document.querySelector('[data-testid="property-address"]')
                || document.querySelector('.b99b6ef58f.d82ad95755.a9fad2f758')
                || document.querySelector('#showMap2 .hp_address_subtitle');
            if (!box) return '';
            const address = box.cloneNode(true);
            address.querySelectorAll('[aria-hidden="true"], button, script')
                .forEach(el => el.remove());
            return address.textContent.replace(/\\s+/g, ' ').trim().normalize('NFC');
        }""",
    )


async def gallery_urls(page: Page) -> list[str]:
    paths: dict[str, str] = {}
    for selector in GALLERY:
        urls = (
            await page.locator(selector)
            .first.locator("img")
            .evaluate_all(
                "imgs => imgs.map(img => img.currentSrc || img.src || '')",
            )
        )
        for url in urls:
            parsed = urlsplit(urljoin(page.url, url))
            if (
                parsed.scheme == "https"
                and (parsed.hostname or "").endswith(".bstatic.com")
                and parsed.path.startswith("/xdata/images/hotel/")
            ):
                paths.setdefault(parsed.path.rsplit("/", 1)[-1], parsed.geturl())
        if paths:
            break
    return list(paths.values())[:MAX_IMAGES]


def compact(text: str) -> str:
    return unicodedata.normalize("NFC", " ".join(text.split()))


async def collect_reviews(page: Page, reviews: list[BookingReview]) -> None:
    trigger = page.locator(REVIEW_LINK).filter(visible=True).first
    if await trigger.count():
        await trigger.click()
    elif not await page.locator(REVIEW).filter(visible=True).count():
        return

    await page.locator(REVIEW).filter(visible=True).first.wait_for()
    dialog = page.get_by_role("dialog").filter(has=page.locator(REVIEW)).first
    scope = dialog if await dialog.count() else page
    cards = scope.locator(REVIEW).filter(visible=True)
    while True:
        entries = await cards.evaluate_all(
            """cards => cards.map(card => {
                const text = el => (el.innerText || '').trim();
                const content = card.querySelectorAll(
                    '[data-testid="review-positive-text"], '
                    + '[data-testid="review-negative-text"]');
                const parts = content.length ? [...content] : [...card.querySelectorAll(
                    '.b99b6ef58f.b98c7f5ce8 span')];
                return {
                    title: card.querySelector('h4')?.innerText || '',
                    content: [...new Set(parts.map(text).filter(Boolean))],
                };
            })""",
        )
        remaining = MAX_REVIEWS - len(reviews)
        for entry in entries[:remaining]:
            reviews.append(
                BookingReview(
                    index=len(reviews) + 1,
                    key_review=compact(entry["title"]),
                    detail_review="\n".join(compact(part) for part in entry["content"]),
                )
            )
        if len(reviews) == MAX_REVIEWS or not entries:
            break
        pagination = scope if scope is dialog else page.locator("#blockdisplay4")
        next_page = next_button(pagination)
        if not await next_page.count() or not await next_page.is_enabled():
            break
        previous = await cards.all_inner_texts()
        await next_page.click()
        await page.wait_for_function(
            """({selector, previous}) => {
                const texts = [...document.querySelectorAll(selector)]
                    .filter(el => el.getClientRects().length).map(el => el.innerText);
                return texts.length && texts.some(text => !previous.includes(text));
            }""",
            arg={
                "selector": (
                    f':is(dialog, [role="dialog"]) {REVIEW}'
                    if scope is dialog
                    else REVIEW
                ),
                "previous": previous,
            },
        )


def atomic_write(path: Path, contents: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(contents)
            stream.flush()
            os.fsync(stream.fileno())
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


@contextmanager
def lock_output(directory: Path):
    import fcntl

    directory.mkdir(parents=True, exist_ok=True)
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


async def download_images(
    page: Page,
    urls: list[str],
    folder: Path,
) -> list[BookingImage]:
    from playwright.async_api import Error as PlaywrightError

    images = []
    for index, url in enumerate(urls, start=1):
        photo = BookingImage(index=index, original_url=url)
        images.append(photo)
        try:
            response = await page.context.request.get(
                url,
                headers={"Referer": page.url},
                timeout=15000,
            )
            try:
                mime = response.headers.get("content-type", "").split(";", 1)[0]
                extensions = {
                    "image/jpeg": "jpg",
                    "image/png": "png",
                    "image/webp": "webp",
                    "image/avif": "avif",
                }
                if not response.ok or mime not in extensions:
                    logger.warning(
                        "Không tải được ảnh %s (HTTP %s, %s)",
                        url,
                        response.status,
                        mime,
                    )
                    continue
                data = await response.body()
                if not data:
                    continue
                digest = hashlib.sha256(data).hexdigest()
                path = folder / f"{index:02d}-{digest}.{extensions[mime]}"
                if not path.is_file():
                    atomic_write(path, data)
                photo.local_path = str(
                    path.relative_to(ROOT) if path.is_relative_to(ROOT) else path
                )
            finally:
                await response.dispose()
        except PlaywrightError as exc:
            logger.warning("Không tải được ảnh %s (%s)", url, type(exc).__name__)
    return images


async def collect_property(
    page: Page,
    card: dict,
    province: dict,
    stay: BookingStay,
    scraped_at: datetime,
    images_dir: Path,
) -> BookingCommentRecord:
    from playwright.async_api import Error as PlaywrightError

    canonical = property_url(card["url"])
    identity = json.dumps([province["geo_id"], canonical, stay.model_dump(mode="json")])
    record = BookingCommentRecord(
        record_id=hashlib.sha256(identity.encode()).hexdigest(),
        province_id=province["geo_id"],
        province=province["geo_name"],
        stay=stay,
        entity_name=compact(card["name"]),
        source_url=card["url"],
        canonical_url=canonical,
        price_raw=card["price"],
        price_vnd=vnd_amount(card["price"]),
        rating=review_score(card["score"]),
        scraped_at=scraped_at,
    )
    try:
        response = await page.goto(record.source_url, wait_until="domcontentloaded")
        if response is None or not response.ok or not property_url(page.url):
            status = response.status if response else "?"
            raise RuntimeError(f"Trang chi tiết không truy cập được (HTTP {status})")
        record.address = await read_address(page)
        record.images = await download_images(
            page,
            await gallery_urls(page),
            images_dir / record.record_id,
        )
    except (PlaywrightError, RuntimeError) as exc:
        record.status = "error"
        record.error = str(exc).splitlines()[0]
    else:
        try:
            await collect_reviews(page, record.reviews)
        except PlaywrightError as exc:
            record.error = f"Không đọc được phần đánh giá ({type(exc).__name__})"

    record.missing_fields = [
        field
        for field, missing in (
            ("price_raw", not record.price_raw),
            ("rating", record.rating is None),
            ("address", not record.address),
            ("images", record.images_downloaded < MAX_IMAGES),
            (
                "reviews",
                not any(
                    item.key_review or item.detail_review for item in record.reviews
                ),
            ),
        )
        if missing
    ]
    if record.status == "ok" and (record.missing_fields or record.error):
        record.status = "partial"
    return record


def comparable(record: BookingCommentRecord) -> dict:
    data = record.model_dump(exclude={"scraped_at", "source_url"})
    for image in data["images"]:
        image["original_url"] = urlsplit(image["original_url"]).path
    return data


def load_records(path: Path) -> dict[tuple[str, str], BookingCommentRecord]:
    if not path.exists():
        return {}
    rows = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(rows, list):
        raise ValueError(f"File JSON đầu ra phải chứa danh sách bản ghi: {path}")
    records = {}
    statuses = {"error": 0, "partial": 1, "ok": 2}
    for row in rows:
        record = BookingCommentRecord.model_validate(row)
        url = property_url(record.canonical_url) or property_url(record.source_url)
        if not url:
            raise ValueError(f"Bản ghi {record.record_id} thiếu URL chỗ nghỉ: {path}")
        key = (record.province_id, url)
        old = records.get(key)
        if old is None or statuses[record.status] >= statuses[old.status]:
            records[key] = record
    return records


def save_records(
    path: Path, records: dict[tuple[str, str], BookingCommentRecord]
) -> None:
    rows = [row.model_dump(mode="json") for row in records.values()]
    atomic_write(path, (json.dumps(rows, ensure_ascii=False, indent=2) + "\n").encode())


async def crawl(args: argparse.Namespace) -> int:
    provinces = load_provinces(args.provinces)
    scraped_at = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
    legacy_output = args.output.resolve() if args.output else None
    output = legacy_output.parent if legacy_output else args.output_dir.resolve()
    custom_images = args.images_dir.resolve() if args.images_dir else None
    with lock_output(output):
        legacy_records = load_records(legacy_output) if legacy_output else None
        pending = []
        slugs = set()
        for province in provinces:
            province_id, name = province["geo_id"], province["geo_name"]
            if legacy_output:
                path = legacy_output
                images_dir = custom_images or output / "images"
                records = legacy_records
            else:
                slug = province_slug(province_id)
                if slug in slugs:
                    raise ValueError(f"Hai mã tỉnh trùng tên thư mục {slug!r}")
                slugs.add(slug)
                folder = output / slug
                path = folder / "booking_comments.json"
                images_dir = (
                    custom_images / slug if custom_images else folder / "images"
                )
                records = load_records(path)
                if any(saved_id != province_id for saved_id, _ in records):
                    raise ValueError(
                        f"File chứa bản ghi khác mã tỉnh {province_id!r}: {path}"
                    )
            known_urls = {
                url
                for (saved_id, url), record in records.items()
                if saved_id == province_id and record.status != "error"
            }
            if len(known_urls) >= args.limit:
                logger.info("%s: đã có %d chỗ nghỉ, bỏ qua", name, len(known_urls))
            else:
                pending.append((province, path, images_dir, records, known_urls))

        if not pending:
            logger.info("Thành công, không có dữ liệu mới được cập nhật")
            return 0

        from playwright.async_api import Error as PlaywrightError
        from playwright.async_api import async_playwright

        stay = search_stay(args.search_url)
        updated = failures = 0
        async with async_playwright() as playwright:
            try:
                browser = await playwright.chromium.launch(
                    headless=not args.headed,
                    executable_path=args.chromium_path,
                )
            except PlaywrightError as exc:
                raise RuntimeError(str(exc)) from exc
            try:
                context = await browser.new_context(
                    locale="vi-VN", timezone_id="Asia/Ho_Chi_Minh"
                )
                search = await context.new_page()
                detail = await context.new_page()
                try:
                    response = await search.goto(
                        args.search_url,
                        wait_until="domcontentloaded",
                    )
                except PlaywrightError as exc:
                    raise RuntimeError(str(exc).splitlines()[0]) from exc
                if response is None or not response.ok:
                    status = response.status if response else "?"
                    raise RuntimeError(f"Không mở được trang tìm kiếm (HTTP {status})")
                try:
                    await search.locator(SEARCH_BOX).locator(LOCATION).first.wait_for()
                except PlaywrightError as exc:
                    raise RuntimeError(
                        "Không thấy ô tìm điểm đến trên Booking.com"
                    ) from exc
                for province, path, images_dir, records, known_urls in pending:
                    name = province["geo_name"]
                    starting_count = len(known_urls)
                    try:
                        await search_province(search, name, args.search_url)
                        async for card in province_listings(search, known_urls):
                            record = await collect_property(
                                detail, card, province, stay, scraped_at, images_dir
                            )
                            url = record.canonical_url
                            key = (record.province_id, url)
                            old = records.get(key)
                            if record.status != "ok":
                                logger.warning(
                                    "%s: %s (%s)",
                                    record.entity_name,
                                    record.status,
                                    record.error or ", ".join(record.missing_fields),
                                )
                            if record.status == "error":
                                failures += 1
                            else:
                                known_urls.add(url)
                            if old is None or comparable(old) != comparable(record):
                                records[key] = record
                                save_records(path, records)
                                updated += 1
                            if len(known_urls) >= args.limit:
                                break
                    except (PlaywrightError, RuntimeError, ValueError) as exc:
                        failures += 1
                        logger.error("%s: %s", name, str(exc).splitlines()[0])
                    logger.info(
                        "%s: %d/%d chỗ nghỉ, thêm %d URL hợp lệ",
                        name,
                        len(known_urls),
                        args.limit,
                        len(known_urls) - starting_count,
                    )
            finally:
                await browser.close()
        if not updated and not failures:
            logger.info("Thành công, không có dữ liệu mới được cập nhật")
        else:
            logger.info(
                "%d bản ghi cập nhật, %d lỗi. Đầu ra: %s",
                updated,
                failures,
                legacy_output or output,
            )
        return int(bool(failures))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provinces", type=Path, default=DEFAULT_PROVINCES)
    parser.add_argument("--search-url", default=DEFAULT_SEARCH_URL)
    parser.add_argument(
        "--limit",
        type=int,
        choices=range(1, MAX_PROPERTIES + 1),
        default=MAX_PROPERTIES,
        metavar="1–15",
        help="Số URL chỗ nghỉ cần có mỗi tỉnh (mặc định: 15)",
    )
    destination = parser.add_mutually_exclusive_group()
    destination.add_argument("--output-dir", type=Path, default=PROVINCE_DIR)
    destination.add_argument("--output", type=Path, help="Ghi tất cả vào một JSON")
    parser.add_argument("--images-dir", type=Path)
    parser.add_argument("--headed", action="store_true")
    parser.add_argument("--chromium-path", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        return asyncio.run(crawl(args))
    except BlockingIOError:
        logger.error("Đã có collector chạy trong thư mục chứa file đầu ra")
    except ModuleNotFoundError as exc:
        if exc.name != "playwright":
            raise
        logger.error(
            "Cần cài Playwright theo ingestion/requirements.txt và chạy "
            "python -m playwright install chromium"
        )
    except (OSError, RuntimeError, ValueError) as exc:
        logger.error("%s", exc)
    return 1


if __name__ == "__main__":
    sys.exit(main())
