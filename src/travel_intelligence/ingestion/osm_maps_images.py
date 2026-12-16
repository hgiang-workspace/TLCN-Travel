"""Run the established Maps photo workflow over every eligible OSM attraction."""

from __future__ import annotations

import argparse
import csv
import fcntl
import json
import logging
import math
import os
import re
import shutil
import signal
import threading
import time
from collections import Counter
from pathlib import Path
from urllib.parse import quote, unquote, urlparse

from PIL import Image
from playwright.sync_api import TimeoutError as BrowserTimeout
from playwright.sync_api import sync_playwright
from tqdm import tqdm

from travel_intelligence.common.configuration import REPOSITORY_ROOT, load_yaml
from travel_intelligence.ingestion.osm_images import (
    Network,
    Paused,
    atomic,
    encode_jpeg,
    normalize,
    now,
    source_places,
)

LOG = logging.getLogger(__name__)
FINAL = {"completed", "partial", "no_images", "failed"}
STOP = False
STOP_REASON = "operator"


def request_stop(*_):
    global STOP
    STOP = True


class Stopped(Exception):
    pass


def stop_check():
    if STOP:
        raise Stopped(
            "Run time budget reached"
            if STOP_REASON == "time_limit"
            else "Stop requested by operator"
        )


def request_time_stop():
    global STOP, STOP_REASON
    STOP_REASON = "time_limit"
    STOP = True


def csv_places(path):
    rows, seen = [], set()
    with path.open(encoding="utf-8-sig", newline="") as stream:
        for raw in csv.DictReader(stream):
            row = dict(raw)
            kind, identity = row.get("osm_type"), int(row.get("osm_id", 0))
            expected = f"{kind}_{identity}"
            if kind not in {"node", "way", "relation"} or identity <= 0:
                raise ValueError("Invalid OSM identity in CSV")
            if row.get("place_id") != expected or expected in seen:
                raise ValueError("Duplicate or inconsistent place_id in CSV")
            if (
                row.get("category") != "attraction"
                or not row.get("place_name", "").strip()
                or not row.get("province_name", "").strip()
            ):
                raise ValueError("CSV contains an ineligible attraction")
            query = row["place_name"] + " " + row["province_name"]
            if row.get("search_query") and row["search_query"] != query:
                raise ValueError("CSV search_query differs from name plus province")
            row.update(osm_id=identity, search_query=query)
            for key in ("latitude", "longitude"):
                row[key] = float(row[key]) if row.get(key) else None
            seen.add(expected)
            rows.append(row)
    return rows


def append(path, row):
    with path.open("ab") as stream:
        stream.write((json.dumps(row, ensure_ascii=False) + "\n").encode())
        stream.flush()
        os.fsync(stream.fileno())


def read_journal(path):
    if not path.exists():
        return []
    rows = []
    with path.open("rb+") as stream:
        while True:
            position = stream.tell()
            line = stream.readline()
            if not line:
                break
            try:
                if not line.endswith(b"\n"):
                    raise ValueError("torn journal tail")
                rows.append(json.loads(line))
            except (ValueError, UnicodeDecodeError):
                if stream.read(1):
                    raise RuntimeError(f"Corrupt journal before final line: {path}")
                stream.seek(position)
                stream.truncate()
                stream.flush()
                os.fsync(stream.fileno())
                LOG.warning("Recovered incomplete journal tail in %s", path)
                break
    return rows


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def valid_image(path, record, config):
    try:
        if path.stat().st_size != record["bytes"]:
            return False
        with Image.open(path) as image:
            valid = image.format == "JPEG" and 0 < image.width <= config["max_width"]
            valid &= image.size == (record["width"], record["height"])
            image.verify()
        return valid
    except (OSError, ValueError, KeyError):
        return False


class Store:
    def __init__(self, output, config):
        self.output, self.config = output, config
        self.states, self.metadata = {}, {}
        self.commits = 0
        self.attempted_this_run = 0
        self.run_work_count = 0
        for row in read_journal(output / "checkpoint.jsonl"):
            self.states[row["place_id"]] = row
        for row in read_journal(output / "metadata.jsonl"):
            row.setdefault("google_place_name", None)
            self.metadata[row["image_id"]] = row
        for state in self.states.values():
            pending = state.get("pending_image")
            if pending and valid_image(output / pending["local_path"], pending, config):
                if pending["image_id"] not in self.metadata:
                    append(output / "metadata.jsonl", pending)
                    self.metadata[pending["image_id"]] = pending
            state.pop("pending_image", None)
        invalid = [
            k
            for k, r in self.metadata.items()
            if not valid_image(output / r["local_path"], r, config)
        ]
        for key in invalid:
            record = self.metadata.pop(key)
            self.states.setdefault(record["place_id"], {})["status"] = "pending"
            self.failure(record, "invalid_or_missing_image", key)
        # Reconcile metadata before any new request, retaining only valid rows.
        atomic(output / "metadata.jsonl", list(self.metadata.values()), jsonl=True)
        self.byplace = {}
        for record in self.metadata.values():
            self.byplace.setdefault(record["place_id"], []).append(record)
        self.compact()

    def compact(self):
        atomic(self.output / "checkpoint.jsonl", list(self.states.values()), jsonl=True)
        sync_directory(self.output)
        self.commits = 0

    def checkpoint(self, place, status, **changes):
        pid = place["place_id"]
        state = self.states.setdefault(pid, {"place_id": pid})
        state.update(
            status=status,
            search_query=place["search_query"],
            updated_at=now(),
            **changes,
        )
        append(self.output / "checkpoint.jsonl", state)
        self.commits += 1
        if self.commits >= self.config["checkpoint_compact_every"]:
            self.compact()
        return state

    def records(self, pid):
        return list(self.byplace.get(pid, []))

    def failure(self, place, reason, detail=""):
        append(
            self.output / "failed_places.jsonl",
            {
                "place_id": place["place_id"],
                "place_name": place.get("place_name"),
                "province_name": place.get("province_name"),
                "reason": reason,
                "detail": str(detail)[:400],
                "recorded_at": now(),
            },
        )

    def save_image(self, place, candidate, encoded, info):
        present = self.records(place["place_id"])
        used = {r["slot"] for r in present}
        slot = next(
            n for n in range(1, self.config["images_per_place"] + 1) if n not in used
        )
        pid = place["place_id"]
        relative = Path("images") / pid / f"image_{slot:03d}.jpg"
        path = self.output / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        record = {
            "image_id": f"{pid}_image_{slot:03d}",
            "place_id": pid,
            "place_name": place["place_name"],
            "google_place_name": candidate.get("google_place_name")
            or self.states[pid].get("google_place_name"),
            "province_name": place["province_name"],
            "search_query": place["search_query"],
            "source": "google_maps",
            "source_url": candidate["source_url"],
            "image_url": candidate["image_url"],
            "author": candidate.get("author"),
            "license": "Permission confirmed by user",
            "license_status": "user_confirmed",
            "local_path": str(relative),
            "collected_at": now(),
            "image_key": candidate["image_key"],
            "slot": slot,
            **info,
        }
        # Commit intent before renaming so interruption cannot lose image metadata.
        self.checkpoint(place, "processing", pending_image=record)
        temporary = path.with_suffix(".jpg.part")
        with temporary.open("wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(path)
        sync_directory(path.parent)
        append(self.output / "metadata.jsonl", record)
        self.metadata[record["image_id"]] = record
        self.byplace.setdefault(pid, []).append(record)
        self.states[pid].pop("pending_image", None)
        self.checkpoint(place, "processing")
        return record


class MapsPhotos:
    """Reuse the proven Search -> View photos -> Googleusercontent flow."""

    def __init__(self, config, network):
        self.config, self.network = config, network
        self.driver = self.browser = self.context = self.page = None
        self.refusal = None
        self.google_place_name = None
        self.driver = sync_playwright().start()
        options = {"headless": config["headless"]}
        executable = os.getenv(config["browser_executable_env"]) or shutil.which(
            "chromium-browser"
        )
        if executable:
            options["executable_path"] = executable
        self.browser = self.driver.chromium.launch(**options)
        self.context = self.browser.new_context(
            locale="vi-VN", viewport={"width": 1440, "height": 1000}
        )

    def close_page(self):
        if self.page:
            self.page.close()
            self.page = None

    def close(self):
        self.close_page()
        if self.context:
            self.context.close()
        if self.browser:
            self.browser.close()
        if self.driver:
            self.driver.stop()

    def guard(self):
        stop_check()
        if self.refusal:
            raise Paused(self.refusal)
        text = self.page.locator("body").inner_text(timeout=4000).lower()
        if (
            "/sorry/" in self.page.url
            or self.page.locator(
                '#captcha-form,form[action*="Captcha"],iframe[src*="recaptcha"]:visible'
            ).count()
            or any(
                p in text
                for p in (
                    "unusual traffic",
                    "our systems have detected",
                    "access denied",
                    "verify you are human",
                    "lưu lượng truy cập bất thường",
                )
            )
        ):
            raise Paused("Google CAPTCHA or access refusal")
        if urlparse(self.page.url).hostname == "consent.google.com":
            raise Paused("Google consent requires operator attention")

    def pace(self):
        stop_check()
        delay = (
            self.network.last_request
            + self.config["request_interval_seconds"]
            - time.monotonic()
        )
        if delay > 0:
            time.sleep(delay)
        self.network.last_request = time.monotonic()

    def monitor(self, response):
        if response.status in (401, 403, 429) and response.request.resource_type in (
            "document",
            "xhr",
            "fetch",
            "image",
        ):
            self.refusal = f"Google returned HTTP {response.status}"

    def candidate(self, url, source_url, author=None):
        parsed = urlparse(url)
        if parsed.scheme != "https" or not (parsed.hostname or "").endswith(
            ".googleusercontent.com"
        ):
            return None
        if not re.search(r"/(p|grass-cs|gps-cs|proxy)/", parsed.path):
            return None
        key = re.sub(r"=(?:w\d+|s\d+)[^/?]*$", "", parsed.path)
        sized = re.sub(r"=(?:w\d+|s\d+)[^/?]*$", "", url)
        sized += f"=w{self.config['max_width']}"
        return {
            "image_key": parsed.hostname + key,
            "image_url": sized,
            "source_url": source_url,
            "author": author,
            "google_place_name": self.google_place_name,
        }

    def current(self):
        match = re.search(r"!6s([^!]+)!7i(\d+)!8i(\d+)", self.page.url)
        if not match:
            return None
        author = self.page.locator(
            'a[href*="/maps/contrib/"]:visible'
        ).all_text_contents()
        author = next((a.strip() for a in author if a.strip()), None)
        return self.candidate(unquote(match[1]), self.page.url, author)

    def discover(self, place, saved_keys):
        self.close_page()
        self.google_place_name = None
        self.page = self.context.new_page()
        self.page.set_default_timeout(self.config["timeout_seconds"] * 1000)
        self.page.on("response", self.monitor)
        self.refusal = None
        query = place["place_name"] + " " + place["province_name"]
        url = self.config["maps_homepage"].rstrip("/") + "/" + quote(query, safe="")
        self.network.permit(url)
        self.pace()
        response = self.page.goto(url, wait_until="domcontentloaded")
        if response and response.status in (401, 403, 429):
            raise Paused(f"Google returned HTTP {response.status}")
        self.guard()
        try:
            self.page.wait_for_function("""() => {
                const heading = [...document.querySelectorAll('h1')]
                    .some(h => h.innerText.trim());
                const empty = /không tìm thấy|không có kết quả|can't find|no results/i;
                return heading || empty.test(document.body.innerText);
            }""")
        except BrowserTimeout:
            self.guard()
            raise ValueError("place_panel_timeout") from None
        self.guard()
        titles = self.page.locator("h1:visible").all_text_contents()
        if not titles:
            return [], True
        expected = normalize(place["place_name"])
        matching = next(
            (t for t in titles if expected == normalize(t) or expected in normalize(t)),
            None,
        )
        self.google_place_name = (matching or titles[0]).strip()
        if matching is None:
            LOG.warning(
                "Place name differs %s OSM=%r Google=%r continuing image collection",
                place["place_id"],
                place["place_name"],
                self.google_place_name,
            )
        # Allow the normal Maps client route to expose its place coordinates.
        try:
            self.page.wait_for_function(
                """() => location.href.includes('!3d') ||
                location.href.includes('/maps/place/')""",
                timeout=10000,
            )
        except BrowserTimeout:
            pass
        self.guard()
        coordinate = re.search(r"!3d(-?[\d.]+)!4d(-?[\d.]+)", self.page.url)
        if (
            coordinate
            and place.get("latitude") is not None
            and place.get("longitude") is not None
        ):
            lat, lon = map(float, coordinate.groups())
            a, b = map(math.radians, (lat, place["latitude"]))
            delta = math.radians(lon - place["longitude"])
            distance = (
                6371
                * 2
                * math.asin(
                    min(
                        1,
                        math.sqrt(
                            math.sin((a - b) / 2) ** 2
                            + math.cos(a) * math.cos(b) * math.sin(delta / 2) ** 2
                        ),
                    )
                )
            )
            if distance > self.config["place_match_max_distance_km"]:
                raise ValueError(f"place_position_mismatch_{distance:.1f}_km")
        elif normalize(place["province_name"]) not in normalize(
            self.page.locator("body").inner_text()
        ):
            raise ValueError("place_location_not_verified")
        panel_url = self.page.url
        thumbs = self.page.locator('[role="main"] img').evaluate_all("""imgs => imgs
            .filter(i=>i.naturalWidth>=200 && i.naturalHeight>=100)
            .map(i=>({url:i.currentSrc||i.src,alt:i.alt||''}))""")
        candidates = []
        button = self.page.get_by_role(
            "button",
            name=re.compile(
                r"xem (?:tất cả )?ảnh|see photos|view photos|all photos", re.I
            ),
        ).first
        if button.count():
            self.pace()
            button.click()
            try:
                self.page.wait_for_function(
                    "() => /!6s[^!]+!7i\\d+!8i\\d+/.test(location.href)"
                )
            except BrowserTimeout:
                self.guard()
                raise ValueError("photo_viewer_timeout") from None
            self.guard()
            # Condition wait for the visible attribution of the current photo.
            try:
                self.page.locator('a[href*="/maps/contrib/"]:visible').first.wait_for(
                    timeout=4000
                )
            except BrowserTimeout:
                pass
            candidate = self.current()
            if candidate:
                candidates.append(candidate)
            for _ in range(self.config["images_per_place"] - 1):
                next_button = self.page.get_by_role(
                    "button",
                    name=re.compile(
                        r"^(ảnh tiếp theo|next photo|next image|tiếp theo)$", re.I
                    ),
                )
                if not next_button.count():
                    break
                old = self.page.url
                self.pace()
                next_button.first.click()
                try:
                    self.page.wait_for_function(
                        "old => location.href !== old && location.href.includes('!6s')",
                        arg=old,
                    )
                except BrowserTimeout:
                    self.guard()
                    break
                self.guard()
                candidate = self.current()
                if candidate:
                    candidates.append(candidate)
        for thumb in thumbs:
            if any(w in normalize(thumb["alt"]) for w in ("logo", "icon", "avatar")):
                continue
            candidate = self.candidate(thumb["url"], panel_url)
            if candidate:
                candidates.append(candidate)
        unique = {}
        for candidate in candidates:
            if candidate["image_key"] not in saved_keys:
                unique.setdefault(candidate["image_key"], candidate)
        return list(unique.values()), True


def migrate_name_mismatches(store):
    historical = {
        r["place_id"]
        for r in read_journal(store.output / "failed_places.jsonl")
        if "place_name_mismatch" in r.get("detail", "")
        or r.get("reason") == "place_name_mismatch"
    }
    changed = 0
    for state in list(store.states.values()):
        error = state.get("last_error", "") or ""
        mismatch = "place_name_mismatch" in error or (
            not error and state["place_id"] in historical
        )
        if state["status"] != "failed" or not mismatch:
            continue
        for key in (
            "candidates",
            "rejected_keys",
            "discovery_done",
            "exhausted",
            "pause_reason",
            "pending_image",
        ):
            state.pop(key, None)
        store.checkpoint(
            state,
            "pending",
            last_error=None,
            previous_error=error or "place_name_mismatch",
            retry_reason="name_check_changed_to_warning",
        )
        changed += 1
    if changed:
        store.compact()
        LOG.info("Moved %s former name mismatch failures to pending", changed)
    return changed


def progress_completed(store, places):
    return sum(
        store.states.get(p["place_id"], {}).get("status") in FINAL for p in places
    )


def summary(store, places, started, initial, status, input_counts, **extra):
    ids = {p["place_id"] for p in places}
    states = [s for k, s in store.states.items() if k in ids]
    records = [r for r in store.metadata.values() if r["place_id"] in ids]
    counts = Counter(s["status"] for s in states)
    processed = sum(counts[k] for k in FINAL)
    elapsed = time.monotonic() - started
    speed = store.attempted_this_run / elapsed if elapsed else 0
    result = {
        **input_counts,
        "status": status,
        "updated_at": now(),
        "pid": os.getpid(),
        "eligible_places": len(places),
        "processed_places": processed,
        "states": dict(counts),
        "places_with_images": len({r["place_id"] for r in records}),
        "images_saved": len(records),
        "failed_places": counts["failed"],
        "total_image_bytes": sum(r["bytes"] for r in records),
        "elapsed_seconds": round(elapsed, 2),
        "eta_seconds": round((store.run_work_count - store.attempted_this_run) / speed)
        if speed and status == "running"
        else None,
        **extra,
    }
    atomic(store.output / "summary.json", result)
    return result


def main(argv=None):
    global STOP, STOP_REASON
    STOP = False
    STOP_REASON = "operator"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--retry-failed", action="store_true")
    parser.add_argument("--config", default="configs/osm/images.yaml")
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--confirmed-permission", action="store_true")
    parser.add_argument("--input-csv", type=Path)
    parser.add_argument("--max-runtime-seconds", type=float)
    args = parser.parse_args(argv)
    if not args.confirmed_permission:
        parser.error(
            "Supply --confirmed-permission for the authorized collection scope"
        )
    if args.max_runtime_seconds is not None and args.max_runtime_seconds <= 0:
        parser.error("max-runtime-seconds must be positive")
    config = load_yaml(args.config)
    if args.input_csv is None and config.get("input_csv"):
        args.input_csv = Path(config["input_csv"])
        if not args.input_csv.is_absolute():
            args.input_csv = REPOSITORY_ROOT / args.input_csv
    for key in (
        "images_per_place",
        "max_width",
        "max_image_bytes",
        "max_image_pixels",
        "checkpoint_compact_every",
        "browser_restart_every",
    ):
        if not isinstance(config[key], int) or config[key] < 1:
            parser.error(f"{key} must be a positive integer")
    if config["images_per_place"] > 3 or not 1 <= config["jpeg_quality"] <= 100:
        parser.error("Require at most three images and JPEG quality between 1 and 100")
    output = (args.output_dir or REPOSITORY_ROOT / config["output_dir"]).resolve()
    output.mkdir(parents=True, exist_ok=True)
    log_format = "%(asctime)s %(levelname)s %(message)s"
    logging.basicConfig(
        level=logging.INFO,
        format=log_format,
        handlers=[
            logging.FileHandler(output / "crawling.log", encoding="utf-8"),
            logging.StreamHandler(),
        ],
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    for name in ("checkpoint.jsonl", "metadata.jsonl", "failed_places.jsonl"):
        (output / name).touch(exist_ok=True)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, request_stop)
    lock = (output / "crawler.lock").open("a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        LOG.error("Another crawler owns this output directory")
        return 2
    atomic(output / "crawler.pid", os.getpid())
    started = time.monotonic()
    timer = None
    if args.max_runtime_seconds is not None:
        timer = threading.Timer(args.max_runtime_seconds, request_time_stop)
        timer.daemon = True
        timer.start()
    maps = None
    store = None
    initial = 0
    places, input_counts = [], {}
    status, pause_reason = "starting", None
    try:
        if args.input_csv:
            places = csv_places(args.input_csv)
            pins, rejected = {}, []
            input_counts = {
                "total_attractions": len(places),
                "eligible": len(places),
                "input_csv": str(args.input_csv.resolve()),
            }
        else:
            pins, places, input_counts, rejected = source_places()
        LOG.info(
            "Official input %s; excluded %s; eligible %s; no sample limit",
            input_counts,
            len(rejected),
            len(places),
        )
        atomic(
            output / "input_snapshot.json",
            {
                "snapshots": pins,
                "counts": input_counts,
                "permission": "User confirmed authorized scope",
                "selected_at": now(),
            },
        )
        store = Store(output, config)
        migrated = (
            0
            if config.get("skip_failed_on_resume", False)
            else migrate_name_mismatches(store)
        )
        LOG.info("Name mismatch policy migration pending=%s", migrated)
        prior_rejections = {
            (r["place_id"], r["reason"])
            for r in read_journal(output / "failed_places.jsonl")
        }
        for row in rejected:
            reason = ",".join(k for k in ("missing_name", "missing_province") if row[k])
            if (row["place_id"], reason) not in prior_rejections:
                store.failure(row, reason)
        profile = {
            k: config[k] for k in ("max_width", "jpeg_quality", "images_per_place")
        }
        for place in places:
            state = store.states.get(place["place_id"])
            if not state:
                store.states[place["place_id"]] = {
                    "place_id": place["place_id"],
                    "status": "pending",
                    "search_query": place["search_query"],
                }
            elif state.get("profile") and state["profile"] != profile:
                raise RuntimeError(
                    "Processing configuration changed; use a new output directory"
                )
            elif state.get("search_query") != place["search_query"]:
                raise RuntimeError(
                    "Source name or province changed; use a new output directory"
                )
        store.compact()
        work = []
        for place in places:
            state = store.states[place["place_id"]]
            terminal = (
                len(store.records(place["place_id"])) >= config["images_per_place"]
                or state["status"] == "no_images"
                or (state["status"] == "partial" and state.get("exhausted"))
                or (
                    state["status"] == "failed"
                    and config.get("skip_failed_on_resume", False)
                    and not args.retry_failed
                )
            )
            retryable = state["status"] == "failed" or (
                state["status"] == "partial" and not state.get("exhausted")
            )
            if not terminal and (not args.retry_failed or retryable):
                work.append(place)
        initial = progress_completed(store, places)
        store.run_work_count = len(work)
        status = "running"
        summary(store, places, started, initial, status, input_counts, snapshots=pins)
        LOG.info(
            "Input ready. %s places; previous completed states %s", len(places), initial
        )
        agent = os.getenv(
            config["user_agent_env"],
            "travel-intelligent-lakehouse-attraction-images/1.0 "
            "(authorized local collection)",
        )
        with (
            Network(config, agent) as network,
            tqdm(
                total=len(places),
                initial=initial,
                desc="Attraction images",
                unit="place",
                mininterval=1,
                bar_format="{desc}: {percentage:3.0f}%|{bar}| {n_fmt}/{total_fmt} "
                "[{elapsed}, {postfix}]",
            ) as progress,
        ):
            stop_check()
            maps = MapsPhotos(config, network)
            for index, place in enumerate(work):
                stop_check()
                pid = place["place_id"]
                state = store.states[pid]
                records = store.records(pid)
                store.checkpoint(place, "processing", profile=profile)
                had_error = False
                data = encoded = None
                try:
                    candidates = state.get("candidates", [])
                    tried = set(state.get("rejected_keys", []))
                    if not candidates or not state.get("discovery_done"):
                        saved = {r["image_key"] for r in records}
                        discovered, exhausted = maps.discover(place, saved)
                        candidates = list(
                            {
                                c["image_key"]: c for c in candidates + discovered
                            }.values()
                        )
                        store.checkpoint(
                            place,
                            "processing",
                            candidates=candidates,
                            discovery_done=True,
                            exhausted=exhausted,
                            google_place_name=maps.google_place_name,
                        )
                    for candidate in candidates:
                        stop_check()
                        records = store.records(pid)
                        if len(records) >= config["images_per_place"]:
                            break
                        if candidate["image_key"] in tried or candidate[
                            "image_key"
                        ] in {r["image_key"] for r in records}:
                            continue
                        try:
                            network.permit(candidate["image_url"])
                            data, headers = network.get(
                                candidate["image_url"],
                                max_bytes=config["max_image_bytes"],
                            )
                            encoded, info = encode_jpeg(
                                data, headers.get("content-type", ""), config
                            )
                            if any(
                                encoded == (output / r["local_path"]).read_bytes()
                                for r in records
                            ):
                                tried.add(candidate["image_key"])
                                store.checkpoint(
                                    place, "processing", rejected_keys=sorted(tried)
                                )
                                LOG.info("Duplicate image content skipped for %s", pid)
                                continue
                            saved = store.save_image(place, candidate, encoded, info)
                            LOG.info(
                                "Saved %s %sx%s %s bytes",
                                saved["local_path"],
                                saved["width"],
                                saved["height"],
                                saved["bytes"],
                            )
                        except Paused:
                            raise
                        except (ValueError, OSError, RuntimeError) as exc:
                            had_error = True
                            store.failure(
                                place, "image_failed", f"{type(exc).__name__}: {exc}"
                            )
                            if isinstance(exc, ValueError):
                                tried.add(candidate["image_key"])
                            LOG.warning("Image failed %s: %s", pid, exc)
                        store.checkpoint(
                            place, "processing", rejected_keys=sorted(tried)
                        )
                        current = summary(
                            store,
                            places,
                            started,
                            initial,
                            status,
                            input_counts,
                            active_place=pid,
                        )
                        progress.set_postfix(
                            have=current["places_with_images"],
                            images=current["images_saved"],
                            failed=current["failed_places"],
                            MB=f"{current['total_image_bytes'] / 1e6:.1f}",
                            ETA="?"
                            if current["eta_seconds"] is None
                            else f"{current['eta_seconds']}s",
                        )
                    count = len(store.records(pid))
                    terminal = (
                        "completed"
                        if count >= config["images_per_place"]
                        else "partial"
                        if count
                        else "failed"
                        if had_error
                        else "no_images"
                    )
                    store.checkpoint(place, terminal, exhausted=not had_error)
                    LOG.info(
                        "Place %s %s %s/%s photos",
                        pid,
                        terminal,
                        count,
                        config["images_per_place"],
                    )
                except (Paused, Stopped):
                    raise
                except Exception as exc:
                    store.failure(
                        place, "place_failed", f"{type(exc).__name__}: {str(exc)[:250]}"
                    )
                    count = len(store.records(pid))
                    store.checkpoint(
                        place,
                        "partial" if count else "failed",
                        exhausted=False,
                        discovery_done=False,
                        last_error=str(exc)[:250],
                    )
                    LOG.warning(
                        "Place failed %s %s: %s",
                        pid,
                        place["place_name"],
                        str(exc)[:250],
                    )
                finally:
                    del data, encoded
                    maps.close_page()
                    summary(
                        store,
                        places,
                        started,
                        initial,
                        status,
                        input_counts,
                        active_place=None,
                    )
                store.attempted_this_run += 1
                current = summary(store, places, started, initial, status, input_counts)
                progress.update(current["processed_places"] - progress.n)
                progress.set_postfix(
                    have=current["places_with_images"],
                    images=current["images_saved"],
                    failed=current["failed_places"],
                    MB=f"{current['total_image_bytes'] / 1e6:.1f}",
                    ETA="?"
                    if current["eta_seconds"] is None
                    else f"{current['eta_seconds']}s",
                )
                if (index + 1) % config["browser_restart_every"] == 0:
                    maps.close()
                    maps = MapsPhotos(config, network)
        status = "completed"
    except Stopped as exc:
        status = (
            "paused_time_limit" if STOP_REASON == "time_limit" else "paused_operator"
        )
        pause_reason = str(exc)
    except Paused as exc:
        status, pause_reason = "paused_access", str(exc)
        if store:
            active = next(
                (
                    p
                    for p in places
                    if store.states[p["place_id"]]["status"] == "processing"
                ),
                None,
            )
            if active:
                store.checkpoint(active, "processing", pause_reason=pause_reason)
                store.failure(active, "access_paused", pause_reason)
        LOG.error(
            "PAUSED %s. No access-control bypass or automatic restart.", pause_reason
        )
    except Exception as exc:
        status, pause_reason = "failed", f"{type(exc).__name__}: {exc}"
        LOG.exception("Crawler failed")
    finally:
        if timer:
            timer.cancel()
        if maps:
            maps.close()
        if store:
            store.compact()
            final = summary(
                store,
                places,
                started,
                initial,
                status,
                input_counts,
                pause_reason=pause_reason,
            )
            LOG.info("Run ended %s", json.dumps(final, ensure_ascii=False))
        else:
            atomic(
                output / "summary.json",
                {"status": status, "pause_reason": pause_reason, "updated_at": now()},
            )
        (output / "crawler.pid").unlink(missing_ok=True)
        lock.close()
    return 0 if status == "completed" else 75 if status.startswith("paused") else 1
