"""Local image experiment with one cached Google image query per OSM identity."""

from __future__ import annotations

import argparse
import fcntl
import html
import io
import json
import logging
import os
import re
import time
import unicodedata
import warnings
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, unquote, urljoin, urlparse
from uuid import uuid4

import httpx
from fastapi import HTTPException
from PIL import Image, ImageOps
from tqdm import tqdm

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import GoldReadinessError, TrinoDatabase
from travel_intelligence.api.routes.osm import release
from travel_intelligence.common.configuration import REPOSITORY_ROOT, load_yaml

LOG = logging.getLogger(__name__)
FORMATS = {
    "JPEG": ".jpg",
    "PNG": ".png",
    "WEBP": ".webp",
    "GIF": ".gif",
    "TIFF": ".tif",
}


class Paused(RuntimeError):
    """Access refusal or a prerequisite requiring operator attention."""


def now():
    return datetime.now(timezone.utc).isoformat()


def atomic(path, value, jsonl=False):
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as stream:
        if jsonl:
            for row in value:
                stream.write(json.dumps(row, ensure_ascii=False) + "\n")
        else:
            json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    tmp.replace(path)


def normalize(value):
    value = html.unescape(re.sub(r"<[^>]+>", " ", value or ""))
    value = unicodedata.normalize("NFKD", value.lower().replace("đ", "d"))
    return " ".join(re.findall(r"[a-z0-9]+", value))


def source_places():
    db = TrinoDatabase(ApiSettings.from_env())
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(database=db)))
    pins = release(request)
    rows = db.fetch_all(
        """
        WITH provinces AS (
            SELECT osm_type, osm_id,
                   min(CASE WHEN assignment_status = 'assigned'
                       THEN province_id END) AS province_id
            FROM travel.gold_v2.osm_place_destination FOR VERSION AS OF ?
            GROUP BY osm_type, osm_id
            HAVING count(DISTINCT CASE WHEN assignment_status = 'assigned'
                       THEN province_id END) = 1
               AND count_if(assignment_status = 'province_conflict') = 0
        )
        SELECT p.osm_type, p.osm_id, p.subcategory, p.latitude, p.longitude,
               coalesce(nullif(trim(p.name_vi), ''), nullif(trim(p.name), ''),
                        nullif(trim(p.name_en), '')) AS place_name,
               v.province_id, v.name AS province_name
        FROM travel.silver_v2.osm_place FOR VERSION AS OF ? p
        LEFT JOIN provinces m ON m.osm_type = p.osm_type AND m.osm_id = p.osm_id
        LEFT JOIN travel.gold_v2.province FOR VERSION AS OF ? v
          ON v.province_id = m.province_id AND v.valid_to IS NULL
        WHERE p.category = 'attraction'
        ORDER BY p.osm_type, p.osm_id
        """,
        (pins["links"], pins["places"], pins["provinces"]),
    )
    valid = []
    missing = Counter()
    rejected_inputs = []
    for row in rows:
        if not row["place_name"]:
            missing["missing_name"] += 1
        if not row["province_name"] or not row["province_name"].strip():
            missing["missing_province"] += 1
        if not row["place_name"] or not row["province_name"]:
            rejected_inputs.append(
                {
                    "place_id": f"{row['osm_type']}_{row['osm_id']}",
                    "place_name": row["place_name"],
                    "missing_name": not bool(row["place_name"]),
                    "missing_province": not bool(row["province_name"]),
                }
            )
            continue
        row["place_id"] = f"{row['osm_type']}_{row['osm_id']}"
        row["search_query"] = row["place_name"] + " " + row["province_name"]
        valid.append(row)
    return (
        pins,
        valid,
        {"total_attractions": len(rows), "eligible": len(valid), **missing},
        rejected_inputs,
    )


def sample_places(rows, limit):
    # Balance provinces first and subcategories second using existing labels.
    remaining = list(rows)
    provinces, categories = Counter(), Counter()
    result = []
    while remaining and len(result) < limit:
        row = min(
            remaining,
            key=lambda r: (
                provinces[r["province_id"]],
                categories[r["subcategory"]],
                r["place_id"],
            ),
        )
        result.append(row)
        remaining.remove(row)
        provinces[row["province_id"]] += 1
        categories[row["subcategory"]] += 1
    return result


class Network:
    def __init__(self, config, user_agent):
        self.config = config
        self.client = httpx.Client(
            timeout=config["timeout_seconds"],
            headers={
                "User-Agent": user_agent,
                "Accept-Encoding": "identity",
            },
        )
        self.last_request = 0
        self.robots = {}

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.client.close()

    def get(self, url, *, params=None, max_bytes=2_097_152):
        for attempt in range(self.config["retries"] + 1):
            try:
                time.sleep(
                    max(
                        0,
                        self.last_request
                        + self.config["request_interval_seconds"]
                        - time.monotonic(),
                    )
                )
                self.last_request = time.monotonic()
                with self.client.stream("GET", url, params=params) as response:
                    if response.status_code in (401, 403, 429):
                        raise Paused(f"HTTP {response.status_code}: access refused")
                    if response.is_redirect:
                        raise ValueError("redirect_not_downloaded")
                    response.raise_for_status()
                    if int(response.headers.get("content-length", 0)) > max_bytes:
                        raise ValueError("response_too_large")
                    data = bytearray()
                    for chunk in response.iter_bytes():
                        data.extend(chunk)
                        if len(data) > max_bytes:
                            raise ValueError("response_too_large")
                    if "text/html" in response.headers.get("content-type", ""):
                        text = bytes(data).decode("utf-8", errors="ignore").lower()
                        if any(
                            x in text
                            for x in ("captcha", "unusual traffic", "access denied")
                        ):
                            raise Paused("CAPTCHA or access refusal")
                    return bytes(data), response.headers
            except (httpx.TransportError, httpx.HTTPStatusError) as exc:
                temporary = not isinstance(exc, httpx.HTTPStatusError) or (
                    exc.response.status_code in (408, 425, 500, 502, 503, 504)
                )
                if not temporary:
                    raise ValueError(f"HTTP_{exc.response.status_code}") from None
                if attempt >= self.config["retries"]:
                    # Exception URLs may contain API keys. Do not log them.
                    raise RuntimeError(type(exc).__name__) from None
                time.sleep(self.config["backoff_seconds"] * 2**attempt)
        raise RuntimeError("request_failed")

    def json(self, url, **kwargs):
        data, headers = self.get(url, **kwargs)
        if "json" not in headers.get("content-type", ""):
            raise ValueError("expected_json")
        value = json.loads(data)
        if "error" in value:
            raise Paused("Provider returned an API error")
        return value

    def permit(self, url):
        parsed = urlparse(url)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username:
            raise ValueError("unsupported_image_url")
        origin = f"{parsed.scheme}://{parsed.netloc}"
        if origin not in self.robots:
            try:
                data, _ = self.get(origin + "/robots.txt")
            except ValueError as exc:
                if not re.fullmatch(r"HTTP_4\d\d", str(exc)):
                    raise
                # RFC 9309 treats a 4xx robots response as unavailable.
                # Access refusals 401/403/429 already raise Paused in get().
                data = b""
            except RuntimeError:
                # Unknown robot rules are deferred instead of assumed permissive.
                raise ValueError("robots_unavailable") from None
            self.robots[origin] = data.decode("utf-8", errors="replace")
        if not robots_allowed(self.robots[origin], url):
            raise ValueError("robots_disallow")


def robots_allowed(text, url):
    """Use the most specific rule in the global robots group (RFC 9309)."""
    agents, rules, started = [], [], False
    for line in text.splitlines():
        line = line.split("#", 1)[0].strip()
        if ":" not in line:
            continue
        key, value = (part.strip() for part in line.split(":", 1))
        key = key.lower()
        if key == "user-agent":
            if started:
                agents, started = [], False
            agents.append(value.lower())
        elif key in ("allow", "disallow"):
            started = True
            if "*" in agents and value:
                rules.append((key, value))
    parsed = urlparse(url)
    target = parsed.path + ("?" + parsed.query if parsed.query else "")
    matched = []
    for key, value in rules:
        pattern = "^" + re.escape(value).replace(r"\*", ".*")
        if value.endswith("$"):
            pattern = pattern[:-2] + "$"
        if re.search(pattern, target):
            matched.append((len(value.replace("*", "").rstrip("$")), key == "allow"))
    return max(matched, default=(0, True))[1]


class GoogleBrowser:
    """Reuse one context for Search, the Images tab and original previews."""

    def __init__(self, config, network):
        self.config, self.network = config, network
        self.driver = self.browser = self.context = self.page = None
        self.refused = False

    def __enter__(self):
        return self

    def __exit__(self, *_):
        if self.context:
            self.context.close()
        if self.browser:
            self.browser.close()
        if self.driver:
            self.driver.stop()

    def check(self):
        text = self.page.locator("body").inner_text().lower()
        if (
            self.refused
            or "/sorry/" in self.page.url
            or any(
                phrase in text
                for phrase in (
                    "unusual traffic",
                    "captcha",
                    "access denied",
                    "lưu lượng truy cập bất thường",
                    "before you continue to google",
                )
            )
            or urlparse(self.page.url).hostname == "consent.google.com"
        ):
            raise Paused("Google CAPTCHA, consent or access refusal; stopped")

    def pace(self):
        time.sleep(
            max(
                0,
                self.network.last_request
                + self.config["request_interval_seconds"]
                - time.monotonic(),
            )
        )
        self.network.last_request = time.monotonic()

    def start(self):
        homepage = self.config["google_homepage"]
        try:
            self.network.permit(urljoin(homepage, "/search"))
        except ValueError as exc:
            raise Paused("Google Search automation unavailable: " + str(exc)) from None
        from playwright.sync_api import sync_playwright

        self.driver = sync_playwright().start()
        options = {"headless": self.config["headless"]}
        executable = os.getenv(self.config["browser_executable_env"])
        if executable:
            options["executable_path"] = executable
        self.browser = self.driver.chromium.launch(**options)
        self.context = self.browser.new_context(locale="vi-VN")
        self.page = self.context.new_page()
        self.page.set_default_timeout(self.config["timeout_seconds"] * 1000)

        def monitor(response):
            if response.status in (401, 403, 429):
                self.refused = True

        self.page.on("response", monitor)

    def search(self, query):
        try:
            if self.page is None:
                self.start()
            self.pace()
            self.page.goto(
                self.config["google_homepage"], wait_until="domcontentloaded"
            )
            self.check()
            field = self.page.locator('textarea[name="q"], input[name="q"]').first
            field.fill(query)
            self.pace()
            field.press("Enter")
            self.page.wait_for_load_state("domcontentloaded")
            self.check()
            images = self.page.get_by_role(
                "link", name=re.compile(r"^(Hình ảnh|Images)$", re.I)
            ).first
            images.wait_for(state="visible")
            self.pace()
            images.click()
            self.page.wait_for_load_state("domcontentloaded")
            self.check()
            selector = self.config["result_selector"]
            tiles = self.page.locator(selector)
            tiles.first.wait_for(state="visible")
            result = []
            for rank in range(min(tiles.count(), self.config["images_per_place"])):
                tile = tiles.nth(rank)
                title = (
                    tile.inner_text()
                    or tile.locator("img").first.get_attribute("alt")
                    or ""
                )
                # Preserve the first N positions, including unusable results.
                item = {"rank": rank + 1, "title": title, "link": "", "image": {}}
                for href in tile.locator("a[href]").evaluate_all(
                    "nodes => nodes.map(n => n.href)"
                ):
                    params = parse_qs(urlparse(href).query)
                    if params.get("imgurl") and params.get("imgrefurl"):
                        item.update(
                            link=params["imgurl"][0],
                            image={"contextLink": params["imgrefurl"][0]},
                        )
                        break
                if not item["link"]:
                    self.pace()
                    tile.locator("img").first.click()
                    self.check()
                    originals = self.page.locator(
                        self.config["original_image_selector"]
                    )
                    originals.first.wait_for(state="visible")
                    candidates = originals.evaluate_all("""nodes => nodes.map(img => ({
                        link: img.currentSrc || img.src,
                        source: img.closest('a[href]')?.href || '',
                        width: img.naturalWidth, height: img.naturalHeight
                    }))""")
                    for candidate in candidates:
                        host = urlparse(candidate["link"]).hostname or ""
                        if (
                            candidate["link"].startswith("https://")
                            and not host.endswith(
                                ("gstatic.com", "google.com", "googleusercontent.com")
                            )
                            and min(candidate["width"], candidate["height"])
                            >= self.config["min_image_side"]
                            and candidate["source"].startswith("https://")
                        ):
                            item.update(
                                link=candidate["link"],
                                image={"contextLink": candidate["source"]},
                            )
                            break
                result.append(item)
            self.check()
            return result
        except Paused:
            raise
        except Exception as exc:
            if self.page:
                self.check()
            raise Paused(
                "Google browser search incomplete: " + type(exc).__name__
            ) from None


def license_for(item, network, config, evidence):
    url = item.get("link", "")
    source = item.get("image", {}).get("contextLink", "")
    if item.get("permission_confirmation", {}).get("confirmed_by") == "user":
        return "Permission confirmed by user", item["permission_confirmation"]
    supplied = evidence.get(url)
    if (
        supplied
        and supplied.get("source_url") == source
        and all(
            supplied.get(k) is True
            for k in ("download_allowed", "reuse_allowed", "relevant", "not_logo")
        )
        and supplied.get("reviewer")
        and supplied.get("license")
    ):
        return supplied["license"], supplied
    parsed = urlparse(url)
    if parsed.hostname != "upload.wikimedia.org" or not re.fullmatch(
        r"/wikipedia/commons/[0-9a-f]/[0-9a-f]{2}/[^/]+", parsed.path
    ):
        raise ValueError("license_not_verified")
    title = "File:" + unquote(parsed.path.rsplit("/", 1)[-1])
    response = network.json(
        config["commons_endpoint"],
        params={
            "action": "query",
            "format": "json",
            "prop": "imageinfo",
            "titles": title,
            "iiprop": "url|extmetadata",
            "maxlag": "5",
        },
    )
    for page in response.get("query", {}).get("pages", {}).values():
        for info in page.get("imageinfo", []):
            if info.get("url") != url:
                continue
            meta = {
                k: v.get("value", "") for k, v in info.get("extmetadata", {}).items()
            }
            license_url = meta.get("LicenseUrl", "")
            if re.fullmatch(
                r"https?://creativecommons\.org/(licenses/(by|by-sa)/[0-9.]+|"
                r"publicdomain/(zero|mark)/1\.0)/?",
                license_url,
            ):
                return license_url, {"source_url": info.get("descriptionurl"), **meta}
    raise ValueError("license_not_verified")


@contextmanager
def image_limits(config):
    previous = Image.MAX_IMAGE_PIXELS
    Image.MAX_IMAGE_PIXELS = config["max_image_pixels"]
    try:
        yield
    finally:
        Image.MAX_IMAGE_PIXELS = previous


def validate_image(data, content_type, config):
    if not content_type.lower().startswith("image/"):
        raise ValueError("not_image_content_type")
    with image_limits(config), warnings.catch_warnings():
        warnings.simplefilter("error", Image.DecompressionBombWarning)
        with Image.open(io.BytesIO(data)) as image:
            fmt = image.format
            width, height = image.size
            if width * height > config["max_image_pixels"]:
                raise ValueError("image_pixel_limit_exceeded")
            image.verify()
        if fmt not in FORMATS or min(width, height) < config["min_image_side"]:
            raise ValueError("unsupported_or_small_image")
    return FORMATS[fmt]


def encode_jpeg(data, content_type, config):
    validate_image(data, content_type, config)
    with image_limits(config), Image.open(io.BytesIO(data)) as image:
        original_width, original_height = image.size
        maximum = config["max_width"]
        # JPEG draft decoding avoids allocating the full 200 MP sample buffer.
        if image.format == "JPEG" and image.width > maximum:
            image.draft(
                "RGB", (maximum, max(1, original_height * maximum // original_width))
            )
        image = ImageOps.exif_transpose(image)
        if image.width > maximum:
            image.thumbnail(
                (maximum, max(1, round(image.height * maximum / image.width))),
                Image.Resampling.LANCZOS,
            )
        image = image.convert("RGB")
        output = io.BytesIO()
        image.save(output, "JPEG", quality=config["jpeg_quality"], optimize=True)
        encoded = output.getvalue()
        return encoded, {
            "original_width": original_width,
            "original_height": original_height,
            "original_bytes": len(data),
            "width": image.width,
            "height": image.height,
            "bytes": len(encoded),
            "format": "JPEG",
            "max_width": maximum,
            "jpeg_quality": config["jpeg_quality"],
        }


def candidate_relevant(item, place):
    text = normalize(
        " ".join(
            (
                item.get("title", ""),
                item.get("snippet", ""),
                unquote(item.get("link", "")),
            )
        )
    )
    if any(
        re.search(r"\b" + word + r"\b", text)
        for word in ("logo", "icon", "favicon", "logotype", "banner", "poster")
    ):
        return False
    term = normalize(place["place_name"])
    return bool(term) and f" {term} " in f" {text} "


def sync_metadata(output, checkpoint):
    rows = [
        image for p in checkpoint["places"].values() for image in p.get("images", [])
    ]
    atomic(output / "metadata.jsonl", rows, jsonl=True)


def crawl(sample, output, config, report, viewer_candidates=None):
    checkpoint_path = output / "checkpoint.json"
    checkpoint = (
        json.loads(checkpoint_path.read_text())
        if checkpoint_path.exists()
        else {"places": {}}
    )
    method = "maps_viewer" if viewer_candidates is not None else "browser"
    if checkpoint.get("places") and checkpoint.get("search_method") != method:
        raise Paused("Use a separate output directory for a different search method")
    checkpoint["search_method"] = method
    processing = {k: config[k] for k in ("max_width", "jpeg_quality")}
    if checkpoint.get("image_processing") != processing:
        for state in checkpoint["places"].values():
            state.update(images=[], rejected={}, status="new")
        checkpoint["image_processing"] = processing
    sync_metadata(output, checkpoint)
    evidence_path = config.get("license_evidence")
    evidence = {}
    if evidence_path:
        for line in (REPOSITORY_ROOT / evidence_path).read_text().splitlines():
            entry = json.loads(line)
            evidence[entry["image_url"]] = entry
    if not os.getenv(config["user_agent_env"], "").strip():
        raise Paused("Missing configuration: " + config["user_agent_env"])

    def save():
        atomic(checkpoint_path, checkpoint)
        sync_metadata(output, checkpoint)

    with (
        Network(config, os.environ[config["user_agent_env"]]) as network,
        GoogleBrowser(config, network) as browser,
    ):
        for place in tqdm(sample, desc="OSM attractions", unit="place"):
            pid = place["place_id"]
            state = checkpoint["places"].setdefault(
                pid,
                {
                    "search_query": place["search_query"],
                    "images": [],
                    "status": "new",
                },
            )
            if state["search_query"] != place["search_query"]:
                raise Paused("Input changed; use another output directory")
            if state["status"] in ("success", "no_images", "partial"):
                if all((output / i["local_path"]).is_file() for i in state["images"]):
                    if (
                        state.get("target", config["images_per_place"])
                        == config["images_per_place"]
                    ):
                        report["skipped_checkpoint"] += 1
                        continue
                state["images"] = [
                    i for i in state["images"] if (output / i["local_path"]).is_file()
                ]
                state["status"] = "downloading"
            if state["status"] == "search_inflight":
                raise Paused(f"{pid}: prior search outcome unknown; review checkpoint")
            started = time.monotonic()
            try:
                if "candidates" not in state:
                    state["status"] = "search_inflight"
                    save()
                    items = (
                        viewer_candidates[pid]
                        if viewer_candidates is not None
                        else browser.search(place["search_query"])
                    )
                    state["candidates"] = [
                        dict(item, image_id=uuid4().hex) for item in items
                    ]
                    state["status"] = "downloading"
                    save()
                folder = output / pid
                folder.mkdir(exist_ok=True)
                seen = {row["image_url"] for row in state["images"]}
                rejected = state.setdefault("rejected", {})
                transient = False
                for item in state["candidates"]:
                    if len(state["images"]) >= config["images_per_place"]:
                        break
                    url = item.get("link", "")
                    if url in seen or url in rejected:
                        continue
                    try:
                        if not candidate_relevant(item, place):
                            raise ValueError("title_mismatch_or_logo")
                        license_name, details = license_for(
                            item, network, config, evidence
                        )
                        network.permit(url)
                        data, headers = network.get(
                            url, max_bytes=config["max_image_bytes"]
                        )
                        encoded, image_info = encode_jpeg(
                            data, headers.get("content-type", ""), config
                        )
                        path = folder / (item["image_id"] + ".jpg")
                        tmp = path.with_suffix(path.suffix + ".part")
                        tmp.write_bytes(encoded)
                        tmp.replace(path)
                        state["images"].append(
                            {
                                "image_id": item["image_id"],
                                "place_id": pid,
                                "place_name": place["place_name"],
                                "province_name": place["province_name"],
                                "search_query": place["search_query"],
                                "source": "google_maps"
                                if viewer_candidates is not None
                                else "google_images",
                                "source_url": item.get("image", {}).get("contextLink"),
                                "image_url": url,
                                "local_path": str(path.relative_to(output)),
                                "license": license_name,
                                "license_status": "user_confirmed"
                                if item.get("permission_confirmation")
                                else "source_verified",
                                "authors": item.get("authors", []),
                                **image_info,
                                "collected_at": now(),
                            }
                        )
                        atomic(folder / (item["image_id"] + ".license.json"), details)
                        seen.add(url)
                        save()
                    except Paused:
                        raise
                    except (ValueError, OSError, RuntimeError, httpx.HTTPError) as exc:
                        reason = (
                            str(exc)
                            if type(exc) in (ValueError, RuntimeError)
                            else type(exc).__name__
                        )
                        report["errors"][reason] += 1
                        transient |= isinstance(exc, RuntimeError)
                        if not isinstance(exc, RuntimeError):
                            rejected[url] = reason
                        LOG.warning("%s image skipped: %s", pid, reason)
                        save()
                state["status"] = (
                    "retry_download"
                    if transient
                    else (
                        "success"
                        if len(state["images"]) >= config["images_per_place"]
                        else "partial"
                        if state["images"]
                        else "no_images"
                    )
                )
                state["target"] = config["images_per_place"]
                if not state["images"]:
                    LOG.warning("%s no verified images: %s", pid, place["search_query"])
            except Paused:
                if state["status"] == "search_inflight":
                    state["status"] = "new"
                save()
                raise
            finally:
                state["elapsed_seconds"] = (
                    state.get("elapsed_seconds", 0) + time.monotonic() - started
                )
                save()
    return checkpoint


def viewer_sample(path, rows, limit, config):
    """Reuse only the images already selected by the Maps viewer experiment."""
    payload = json.loads(path.read_text())
    places = {row["place_id"]: row for row in rows}
    selected, candidates = [], {}
    for item in payload["results"][:limit]:
        place = places.get(item["place_id"])
        if not place or place["search_query"] != item["search_query"]:
            raise ValueError("Viewer sample differs from current eligible OSM input")
        source_url = item["viewer_url"]
        match = re.search(r"!6s([^!]+)!7i(\d+)!8i(\d+)", source_url)
        if not match:
            raise ValueError("Viewer image URL or dimensions missing")
        preview = unquote(match[1])
        if urlparse(preview).hostname != "lh3.googleusercontent.com":
            raise ValueError("Unexpected viewer image host")
        width = min(int(match[2]), config["max_width"])
        image_url, changed = re.subn(r"=w\d+-h\d+-k-no$", f"=w{width}", preview)
        if not changed:
            raise ValueError("Unknown viewer image size parameters")
        if place["place_id"] in candidates:
            raise ValueError("Duplicate viewer sample identity")
        selected.append(place)
        candidates[place["place_id"]] = [
            {
                "title": place["place_name"],
                "link": image_url,
                "image": {"contextLink": source_url},
                "authors": item.get("author_names", []),
                "permission_confirmation": {
                    "confirmed_by": "user",
                    "verification_method": "user_declaration",
                    "scope": "images in the explicitly selected viewer report",
                    "source_url": source_url,
                    "image_url": image_url,
                },
            }
        ]
    return selected, candidates


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/osm/images.yaml")
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--places-limit", type=int)
    parser.add_argument("--images-per-place", type=int)
    parser.add_argument("--prepare-only", action="store_true")
    parser.add_argument("--viewer-report", type=Path)
    parser.add_argument("--confirmed-permission", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    config = load_yaml(args.config)
    for key in ("places_limit", "images_per_place"):
        override = getattr(args, key)
        if override is not None:
            config[key] = override
    for key in (
        "places_limit",
        "images_per_place",
        "max_image_bytes",
        "max_image_pixels",
        "max_width",
        "jpeg_quality",
        "min_image_side",
    ):
        if not isinstance(config[key], int) or config[key] < 1:
            parser.error(f"{key} must be a positive integer")
    if config["jpeg_quality"] > 100:
        parser.error("jpeg_quality must be between 1 and 100")
    if args.viewer_report and not args.confirmed_permission and not args.prepare_only:
        parser.error("Viewer image downloads require --confirmed-permission")
    if config.get("search_method") != "browser":
        parser.error("search_method must be browser")
    if (
        config["retries"] < 0
        or any(
            config[k] < 0
            for k in ("request_interval_seconds", "timeout_seconds", "backoff_seconds")
        )
        or config["timeout_seconds"] == 0
    ):
        parser.error("invalid timing configuration")
    output = (args.output_dir or REPOSITORY_ROOT / config["output_dir"]).resolve()
    output.mkdir(parents=True, exist_ok=True)
    with (output / "crawler.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        started = time.monotonic()
        report = {
            "status": "starting",
            "started_at": now(),
            "errors": Counter(),
            "skipped_checkpoint": 0,
        }
        try:
            pins, rows, counts, rejected_inputs = source_places()
            report.update(counts, snapshots=pins)
            LOG.info("Input quality counts: %s", counts)
            atomic(output / "skipped_inputs.jsonl", rejected_inputs, jsonl=True)
            viewer_candidates = None
            if args.viewer_report:
                selected, viewer_candidates = viewer_sample(
                    args.viewer_report, rows, config["places_limit"], config
                )
            else:
                selected = sample_places(rows, config["places_limit"])
            report["image_processing"] = {
                k: config[k] for k in ("max_width", "jpeg_quality")
            }
            atomic(output / "sample.jsonl", selected, jsonl=True)
            report.update(
                sample_size=len(selected),
                sample_provinces=len({p["province_id"] for p in selected}),
                sample_subcategories=dict(Counter(p["subcategory"] for p in selected)),
            )
            if not selected:
                raise Paused("No eligible attractions")
            if args.prepare_only:
                report["status"] = "prepared"
            else:
                checkpoint = crawl(selected, output, config, report, viewer_candidates)
                report["status"] = (
                    "retry_needed"
                    if any(
                        checkpoint["places"][p["place_id"]]["status"]
                        == "retry_download"
                        for p in selected
                    )
                    else "completed"
                )
        except (
            Paused,
            RuntimeError,
            httpx.HTTPError,
            GoldReadinessError,
            HTTPException,
            ValueError,
        ) as exc:
            report.update(status="blocked", blocker=str(exc))
            LOG.error("Crawler paused: %s", report["blocker"])
        except KeyboardInterrupt:
            report.update(status="paused", blocker="Interrupted by operator")
        finally:
            checkpoint_path = output / "checkpoint.json"
            cp = (
                json.loads(checkpoint_path.read_text())
                if checkpoint_path.exists()
                else {"places": {}}
            )
            selected_ids = {p["place_id"] for p in locals().get("selected", [])}
            states = [s for pid, s in cp["places"].items() if pid in selected_ids]
            completed = [
                s for s in states if s["status"] in ("success", "partial", "no_images")
            ]
            images = [i for s in states for i in s["images"]]
            found = sum(bool(s["images"]) for s in completed)
            elapsed = sum(s.get("elapsed_seconds", 0) for s in completed)
            report.update(
                finished_at=now(),
                elapsed_seconds=time.monotonic() - started,
                places_processed=len(completed),
                places_with_images=found,
                places_without_images=len(completed) - found,
                images_downloaded=len(images),
                success_rate=found / len(completed) if completed else None,
                mean_place_seconds=elapsed / len(completed) if completed else None,
                total_image_bytes=sum(
                    (output / i["local_path"]).stat().st_size for i in images
                ),
            )
            atomic(output / "report.json", report)
            print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0 if report["status"] in ("completed", "prepared") else 2
