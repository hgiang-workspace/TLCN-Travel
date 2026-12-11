"""Bounded TikTok collection with explicit keyword geography and checkpoints.

Adapted from the owner's Downloads crawler. Defaults to offline PLAN; Playwright
is imported only for explicitly requested collection. No access-control bypass.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import re
import shutil
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit

ROOT = Path(__file__).resolve().parent
LOGGER = logging.getLogger(__name__)
MANUAL_VERIFICATION_TIMEOUT = 300


class AccessRestricted(RuntimeError):
    """Stop the batch on a challenge or access restriction."""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def parse_count(value: str | None) -> int | None:
    """Keep unavailable/ambiguous counters unknown; preserve raw text separately."""
    if not value:
        return None
    text = value.strip().replace("\xa0", " ")
    match = re.fullmatch(r"(\d+(?:[.,]\d+)?)\s*([KMB])", text, re.I)
    if match:
        scale = {"K": 1000, "M": 1000000, "B": 1000000000}[match[2].upper()]
        return int(Decimal(match[1].replace(",", ".")) * scale)
    if re.fullmatch(r"\d+", text):
        return int(text)
    if re.fullmatch(r"\d{1,3}(?:([., ])\d{3})(?:\1\d{3})*", text):
        return int(re.sub(r"[., ]", "", text))
    return None


def video_id(url: str) -> str | None:
    parsed = urlsplit(url)
    if parsed.scheme != "https" or not (
        parsed.hostname == "tiktok.com"
        or (parsed.hostname or "").endswith(".tiktok.com")
    ):
        return None
    match = re.fullmatch(r"/@[^/]+/video/(\d+)/?", parsed.path)
    return match[1] if match else None


def load_keywords(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        required = {"keyword_id", "keyword", "province"}
        if not required.issubset(reader.fieldnames or []):
            raise ValueError("CSV needs keyword_id,keyword,province")
        rows = []
        seen = set()
        for number, source in enumerate(reader, 2):
            row = {key: (source.get(key) or "").strip() for key in required}
            if not all(row.values()) or row["keyword_id"] in seen:
                raise ValueError(
                    f"Missing fields or duplicate keyword_id at line {number}"
                )
            seen.add(row["keyword_id"])
            rows.append(row)
    if not rows:
        raise ValueError("Empty keyword file")
    return rows


def save_batch(path: Path, batch: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    payload = json.dumps(batch, ensure_ascii=False, indent=2, allow_nan=False)
    with temporary.open("w", encoding="utf-8") as handle:
        handle.write(payload + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def add_result(batch, observation, keyword):
    """One observation/video/run; retain every distinct keyword association."""
    current = next(
        (
            row
            for row in batch["observations"]
            if row["video_id"] == observation["video_id"]
        ),
        None,
    )
    if current is None:
        batch["observations"].append(observation)
        current = observation
    pair = (current["video_id"], keyword["keyword_id"])
    if not any((r["video_id"], r["keyword_id"]) == pair for r in batch["associations"]):
        batch["associations"].append(
            {
                **keyword,
                "video_id": current["video_id"],
                "observation_id": current["observation_id"],
                "province_role": "search_target_not_verified_video_location",
                "relevance_status": "unreviewed",
            }
        )


def refresh_urls(batch: dict[str, Any], keyword_id: str, limit: int) -> list[str]:
    """Revisit exact old video IDs without reusing their old measurements."""
    ids = {
        row["video_id"]
        for row in batch["associations"]
        if row["keyword_id"] == keyword_id
    }
    return [
        row["video_url"]
        for row in batch["observations"]
        if row["video_id"] in ids and video_id(row["video_url"]) == row["video_id"]
    ][:limit]


def access_state(driver) -> str | None:
    body = driver.locator("body").inner_text().casefold()
    if any(
        message in body
        for message in (
            "access denied",
            "too many requests",
            "unusual traffic",
        )
    ):
        return "restricted"
    selectors = (
        '[class*="captcha"]',
        '[id*="captcha"]',
        'iframe[src*="captcha"]',
        '[data-e2e="login-modal"]',
    )
    for selector in selectors:
        if any(el.is_visible() for el in driver.locator(selector).all()):
            return "manual_verification"
    if any(
        message in body
        for message in (
            "verify you are human",
            "xác minh bạn là con người",
        )
    ):
        return "manual_verification"
    return None


def assert_access(driver, timeout: float | None = None) -> None:
    timeout = MANUAL_VERIFICATION_TIMEOUT if timeout is None else timeout
    deadline = time.monotonic() + timeout
    announced = False
    while True:
        state = access_state(driver)
        if state is None:
            if announced:
                LOGGER.info("Manual verification cleared; continuing collection")
            return
        if state == "restricted":
            raise AccessRestricted("Access restricted; batch saved, collection stopped")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AccessRestricted("Manual verification timed out; checkpoint retained")
        if not announced:
            LOGGER.warning(
                "Please complete verification manually in Chrome. Waiting up to %ss. "
                "Press Ctrl+C to stop and keep the checkpoint.",
                timeout,
            )
            announced = True
        time.sleep(min(5, remaining))


def first_text(parent, selectors) -> str | None:
    for selector in selectors:
        for element in parent.locator(selector).all():
            text = element.inner_text().strip()
            if text:
                return text
    return None


def search_urls(driver, keyword: str, limit: int, delay: float) -> list[str]:
    driver.goto(
        "https://www.tiktok.com/search?q=" + quote(keyword),
        wait_until="domcontentloaded",
    )
    time.sleep(delay)
    urls = {}
    unchanged = 0
    for _ in range(12):
        assert_access(driver)
        before = len(urls)
        for element in driver.locator('a[href*="/video/"]').all():
            url = (element.get_attribute("href") or "").split("?")[0]
            identifier = video_id(url)
            if identifier:
                urls.setdefault(identifier, url)
            if len(urls) >= limit:
                return list(urls.values())[:limit]
        unchanged = unchanged + 1 if len(urls) == before else 0
        if unchanged >= 3:
            break
        driver.evaluate("window.scrollBy(0, 1200)")
        time.sleep(delay)
    return list(urls.values())[:limit]


COMMENT_CONTAINERS = (
    '[data-e2e="comment-item"]',
    '[class*="DivCommentItemContainer"]',
    '[class*="DivCommentObjectWrapper"]',
)
COMMENT_TEXT = (
    '[data-e2e="comment-level-1"]',
    '[data-e2e="comment-level-2"]',
    'p[data-e2e^="comment-level-"]',
    'span[data-e2e^="comment-level-"]',
    '[class*="CommentText"]',
)


def collect_comments(driver, limit: int, delay: float) -> dict[str, Any]:
    """Bounded rendered-DOM sample; empty collection is never proof of no comments."""
    if limit == 0:
        return {"items": [], "status": "disabled", "matched_selector": None}
    comments = {}
    matched_selector = None
    empty_rounds = 0
    opened = False
    for round_number in range(10):
        assert_access(driver)
        before = len(comments)
        cards = []
        for selector in COMMENT_CONTAINERS:
            cards = driver.locator(selector).all()
            if cards:
                matched_selector = selector
                break
        if not cards and not opened:
            for selector in (
                '[data-e2e="comment-icon"]',
                'button[aria-label*="comment" i]',
                'button[aria-label*="bình luận" i]',
            ):
                buttons = driver.locator(selector).all()
                button = next((el for el in buttons if el.is_visible()), None)
                if button is not None:
                    try:
                        button.click()
                        opened = True
                    except Exception:
                        LOGGER.info("Comment button could not be clicked: %s", selector)
                    if opened:
                        break
        for element in cards:
            # No destructive fallback that strips digits/dates from user text.
            text = first_text(element, COMMENT_TEXT)
            if not text:
                continue
            author = first_text(
                element, ('a[data-e2e*="comment-username"]', 'a[href*="/@"]')
            )
            identifier = hashlib.sha256(
                json.dumps([author, text], ensure_ascii=False).encode()
            ).hexdigest()
            comments.setdefault(
                identifier,
                {
                    "local_comment_key": identifier,
                    "author": author,
                    "text": text,
                    "source_comment_id": None,
                    "dedup_basis": "author_and_text_within_video_not_source_id",
                },
            )
            if len(comments) >= limit:
                return {
                    "items": list(comments.values())[:limit],
                    "status": "sample_limit_reached",
                    "matched_selector": matched_selector,
                }
        empty_rounds = empty_rounds + 1 if len(comments) == before else 0
        LOGGER.info(
            "Comment round %s: %s/%s collected", round_number + 1, len(comments), limit
        )
        # Allow asynchronous rendering rather than stopping after the first empty DOM.
        if empty_rounds >= 4:
            break
        # Reuse visible scroll containers; do not call private endpoints.
        driver.evaluate(
            """
            (selector) => {
            const nodes = [...document.querySelectorAll('div')];
            const node = nodes.find(n => n.querySelector(selector)
                && n.scrollHeight > n.clientHeight + 100);
            if (node) node.scrollTop = node.scrollHeight;
            }
        """,
            ",".join(COMMENT_CONTAINERS),
        )
        time.sleep(delay)
    return {
        "items": list(comments.values())[:limit],
        "status": "partial_sample" if comments else "not_collected",
        "matched_selector": matched_selector,
    }


def collect_video(driver, url: str, batch_id: str, comment_limit: int, delay: float):
    identifier = video_id(url)
    if identifier is None:
        raise ValueError("Not a supported public TikTok video URL")
    driver.goto(url, wait_until="domcontentloaded")
    time.sleep(delay)
    assert_access(driver)
    if video_id(driver.url.split("?")[0]) != identifier:
        raise RuntimeError("Redirected away from requested video; not saved")
    description = first_text(
        driver, ('[data-e2e="browse-video-desc"]', '[data-e2e="video-desc"]')
    )
    counters = {}
    for name, selectors in {
        "like_count": ('[data-e2e="browse-like-count"]', '[data-e2e="like-count"]'),
        "comment_count": (
            '[data-e2e="browse-comment-count"]',
            '[data-e2e="comment-count"]',
        ),
        "share_count": ('[data-e2e="share-count"]', '[data-e2e="browse-share-count"]'),
        "view_count": ('[data-e2e="browse-view-count"]', '[data-e2e="view-count"]'),
    }.items():
        counters[name] = first_text(driver, selectors)
    if description is None and not any(counters.values()):
        raise RuntimeError(
            "No metadata matched; selector/page failure, not a valid empty video"
        )
    collected_at = utc_now()
    posted_date = None
    for selector in (
        'meta[itemprop="uploadDate"]',
        'meta[property="article:published_time"]',
    ):
        elements = driver.locator(selector).all()
        if elements:
            posted_date = elements[0].get_attribute("content") or None
            if posted_date:
                break
    parsed = {name: parse_count(raw) for name, raw in counters.items()}
    comment_sample = collect_comments(driver, comment_limit, delay)
    comments = comment_sample["items"]
    quality = [
        f"MISSING_OR_UNPARSED_{name.upper()}"
        for name, value in parsed.items()
        if value is None
    ]
    if comment_sample["status"] == "not_collected":
        quality.append("COMMENTS_NOT_COLLECTED")
    return {
        "platform": "tiktok",
        "video_id": identifier,
        "video_url": url,
        "observation_id": hashlib.sha256(
            f"{batch_id}|{identifier}".encode()
        ).hexdigest(),
        "batch_id": batch_id,
        "crawl_time": collected_at,
        "observed_at": collected_at,
        "posted_date_raw": posted_date,
        "description": description,
        "author": first_text(driver, ('[data-e2e="browse-username"]',)),
        "hashtags": list(
            dict.fromkeys(
                el.inner_text().strip()
                for el in driver.locator('a[href*="/tag/"]').all()
                if el.inner_text().strip()
            )
        ),
        **parsed,
        "count_text_raw": counters,
        "quality_codes": quality,
        "comments": comments,
        "comment_collection_status": comment_sample["status"],
        "comment_matched_selector": comment_sample["matched_selector"],
        "collected_comment_count": len(comments),
        "comments_completed_at": utc_now(),
    }


def main() -> None:
    global MANUAL_VERIFICATION_TIMEOUT
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--keywords", type=Path, default=ROOT / "key_word.csv")
    parser.add_argument(
        "--keyword-id",
        nargs="+",
        action="extend",
        metavar="ID",
        help="Select keyword IDs from CSV, e.g. --keyword-id 151 152",
    )
    parser.add_argument(
        "--limit-keywords",
        type=int,
        help="Limit selected keywords; defaults to one when no IDs are supplied",
    )
    parser.add_argument("--max-videos", type=int, default=10)
    parser.add_argument("--max-comments", type=int, default=10)
    parser.add_argument("--delay", type=float, default=5)
    parser.add_argument("--resume", type=Path, help="Continue an existing batch")
    parser.add_argument(
        "--refresh-from", type=Path, help="Revisit videos from an old batch"
    )
    parser.add_argument("--execute-crawl", action="store_true")
    parser.add_argument(
        "--headless", action="store_true", help="Run without a browser window"
    )
    parser.add_argument(
        "--executable-path",
        default=os.environ.get("TIKTOK_BROWSER_EXECUTABLE"),
        help="Chromium/Chrome executable; otherwise detect a system browser",
    )
    parser.add_argument(
        "--user-data-dir",
        type=Path,
        default=Path(
            os.environ.get(
                "TIKTOK_USER_DATA_DIR", str(Path.home() / "playwright_tiktok_profile")
            )
        ),
        help="Dedicated persistent TikTok browser profile",
    )
    parser.add_argument("--manual-verification-timeout", type=int, default=300)
    args = parser.parse_args()
    if not 0 <= args.manual_verification_timeout <= 900:
        parser.error("Manual verification timeout must be 0..900 seconds")
    MANUAL_VERIFICATION_TIMEOUT = args.manual_verification_timeout
    if not (
        1 <= args.max_videos <= 100
        and 0 <= args.max_comments <= 100
        and (args.limit_keywords is None or args.limit_keywords > 0)
        and args.delay >= 3
    ):
        parser.error(
            "Use 1..100 videos, 0..100 comments, positive keyword limit, delay >=3"
        )
    all_keywords = load_keywords(args.keywords)
    if args.keyword_id:
        by_id = {row["keyword_id"]: row for row in all_keywords}
        unknown = sorted(set(args.keyword_id) - by_id.keys())
        if unknown:
            parser.error("Unknown keyword-id: " + ", ".join(unknown))
        selected = [by_id[key] for key in dict.fromkeys(args.keyword_id)]
    else:
        selected = all_keywords[: args.limit_keywords or 1]
    if args.limit_keywords is not None:
        selected = selected[: args.limit_keywords]
    config = {
        "keywords": selected,
        "max_videos": args.max_videos,
        "max_comments": args.max_comments,
        "delay": args.delay,
    }
    seed = None
    if args.refresh_from:
        seed_bytes = args.refresh_from.read_bytes()
        seed = json.loads(seed_bytes.decode("utf-8"))
        config["refresh_source_sha256"] = hashlib.sha256(seed_bytes).hexdigest()
    if args.resume:
        batch = json.loads(args.resume.read_text(encoding="utf-8"))
        if batch["run"]["config"] != config:
            parser.error("Resume requires the same selected keywords and limits")
        path = args.resume.resolve()
    else:
        batch_id = (
            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            + "_"
            + uuid.uuid4().hex[:8]
        )
        path = ROOT / "data/raw" / f"tiktok_{batch_id}.json"
        batch = {
            "run": {
                "batch_id": batch_id,
                "raw_format_version": "tiktok-observations-v1",
                "started_at": utc_now(),
                "config": config,
                "status": "planned",
                "keyword_file_sha256": hashlib.sha256(
                    args.keywords.read_bytes()
                ).hexdigest(),
            },
            "observations": [],
            "associations": [],
            "completed_keyword_ids": [],
            "errors": [],
        }
    print(
        json.dumps(
            {
                "mode": "CRAWL" if args.execute_crawl else "PLAN",
                "config": config,
                "output": str(path),
            },
            ensure_ascii=True,
            indent=2,
        )
    )
    if not args.execute_crawl:
        return
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        parser.error(
            "Playwright is missing; use the Python environment running the "
            "TripAdvisor crawler (ingestion/requirements.txt)"
        )
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    executable = args.executable_path
    if executable:
        executable = shutil.which(executable) or str(Path(executable).expanduser())
        if not Path(executable).is_file() or not os.access(executable, os.X_OK):
            parser.error("--executable-path must point to an executable browser")
    else:
        executable = next(
            (
                browser_path
                for name in ("chromium-browser", "chromium", "google-chrome")
                if (browser_path := shutil.which(name))
            ),
            None,
        )
    playwright = sync_playwright().start()
    browser_context = None
    try:
        browser_context = playwright.chromium.launch_persistent_context(
            user_data_dir=str(args.user_data_dir.expanduser().resolve()),
            executable_path=executable,
            headless=args.headless,
            viewport={"width": 1366, "height": 768},
            locale="vi-VN",
            timezone_id="Asia/Ho_Chi_Minh",
        )
        driver = (
            browser_context.pages[0]
            if browser_context.pages
            else browser_context.new_page()
        )
        driver.set_default_navigation_timeout(60000)
        driver.set_default_timeout(10000)
        batch["run"]["status"] = "running"
        save_batch(path, batch)
        for keyword in selected:
            if keyword["keyword_id"] in batch["completed_keyword_ids"]:
                continue
            LOGGER.info("Keyword %s: %s", keyword["keyword_id"], keyword["keyword"])
            urls = (
                refresh_urls(seed, keyword["keyword_id"], args.max_videos)
                if seed is not None
                else search_urls(
                    driver, keyword["keyword"], args.max_videos, args.delay
                )
            )
            failed = not urls
            if not urls:
                batch["errors"].append(
                    {
                        "keyword_id": keyword["keyword_id"],
                        "error": "No video results; not marked complete",
                    }
                )
            for url in urls:
                identifier = video_id(url)
                if any(
                    r["video_id"] == identifier
                    and r["keyword_id"] == keyword["keyword_id"]
                    for r in batch["associations"]
                ):
                    continue
                try:
                    existing = next(
                        (
                            r
                            for r in batch["observations"]
                            if r["video_id"] == identifier
                        ),
                        None,
                    )
                    observation = existing or collect_video(
                        driver,
                        url,
                        batch["run"]["batch_id"],
                        args.max_comments,
                        args.delay,
                    )
                    add_result(batch, observation, keyword)
                    save_batch(path, batch)
                    time.sleep(args.delay)
                except AccessRestricted:
                    raise
                except Exception as exc:
                    failed = True
                    batch["errors"].append({"video_url": url, "error": str(exc)})
                    LOGGER.warning("Video failed: %s", exc)
            if not failed:
                batch["completed_keyword_ids"].append(keyword["keyword_id"])
            save_batch(path, batch)
        batch["run"]["status"] = (
            "complete"
            if all(k["keyword_id"] in batch["completed_keyword_ids"] for k in selected)
            else "partial"
        )
    except (AccessRestricted, KeyboardInterrupt) as exc:
        batch["run"]["status"] = "stopped"
        reason = "Ctrl+C" if isinstance(exc, KeyboardInterrupt) else str(exc)
        LOGGER.warning("Stopped; resume checkpoint retained: %s", reason)
    except Exception:
        batch["run"]["status"] = "failed"
        raise
    finally:
        batch["run"]["updated_at"] = utc_now()
        try:
            save_batch(path, batch)
        finally:
            try:
                if browser_context is not None:
                    browser_context.close()
            except Exception as exc:
                # SIGINT may already have terminated the Playwright driver.
                # Cleanup must preserve the saved result/original crawl error.
                LOGGER.warning("Browser cleanup: %s", exc)
            finally:
                try:
                    playwright.stop()
                except Exception as exc:
                    LOGGER.warning("Playwright cleanup: %s", exc)
    print(
        json.dumps(
            {
                "output": str(path),
                "status": batch["run"]["status"],
                "unique_videos": len(batch["observations"]),
                "keyword_links": len(batch["associations"]),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
