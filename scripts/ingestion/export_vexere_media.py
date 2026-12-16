"""Collect public, undated bus card metadata for the Explore transport tab."""

import csv
import json
import re
import time
import unicodedata
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from urllib.robotparser import RobotFileParser

from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "frontend/public/vexere_media.json"
API = "http://127.0.0.1:8000/api/v1/transport/dashboard"
AGENT = "TravelIntelligenceMedia/1.0"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def read(url):
    request = Request(url, headers={"User-Agent": AGENT})
    with build_opener(NoRedirect).open(request, timeout=18) as response:
        return response.read()


def route(url):
    path = (url or "").split("?", 1)[0]
    if re.fullmatch(r"https://vexere\.com/vi-VN/ve-xe-khach-[a-z0-9-]+\.html", path):
        return path
    return None


def cards(raw, url, operators):
    soup = BeautifulSoup(raw, "html.parser")
    canonical = soup.select_one('link[rel="canonical"]')
    if not canonical or canonical.get("href") != url:
        return []
    result = {}
    for ticket in soup.select(".ticket"):
        img = ticket.select_one("img.operator")
        if not img:
            continue
        name = img.get("alt", "").strip()
        if name not in operators or name in result:
            continue
        src = urljoin(url, img.get("data-src") or img.get("src", ""))
        if urlsplit(src).netloc != "static.vexere.com" or not src.startswith(
            "https://"
        ):
            continue
        item = {"route": url, "operator_name": name, "image_url": src}
        score = ticket.select_one(".rating-score")
        rating = score.parent if score else ticket.select_one(".bus-rating")
        if rating:
            text = rating.get_text(" ", strip=True)
            match = re.match(r"^(\d(?:[.,]\d+)?)\b", text)
            count = re.search(r"\(\s*(\d+)(?:\s+đánh giá)?\s*\)", text)
            if match and 0 < (value := float(match[1].replace(",", "."))) <= 5:
                item["rating"] = value
                if count:
                    item["review_count"] = int(count[1])
        result[name] = item
    return list(result.values())


def province_mapping():
    def rows(filename):
        with (ROOT / "configs/geography" / filename).open(
            encoding="utf-8-sig"
        ) as stream:
            return list(csv.DictReader(stream))

    provinces = {r["province_id"]: r["name"] for r in rows("province.csv")}
    mapping = {
        r["name"]: provinces[r["province_id"]]
        for r in rows("destination.csv")
        if r["province_id"] in provinces
    }
    mapping.update({name: name for name in provinces.values()})
    # ACV's Côn Đảo airport address under the map's pre-merger boundaries.
    mapping["Côn Đảo"] = provinces["ba-ria-vung-tau"]
    # Only accept exact <destination>-<province> pairs in the reviewed route list.
    routes = ROOT / "ingestion/transport/transport_routes.csv"
    with routes.open(encoding="utf-8-sig") as stream:
        for row in csv.DictReader(stream):
            name = row["destination"]
            url = route(row["url"])
            if not url or name in mapping:
                continue
            text = unicodedata.normalize("NFD", name.lower().replace("đ", "d"))
            slug = re.sub(
                r"\s+", "-", "".join(c for c in text if not unicodedata.combining(c))
            )
            for code, label in provinces.items():
                if re.search(
                    rf"-di-{re.escape(slug)}-{re.escape(code)}-\d+t\d+\.html$", url
                ):
                    mapping[name] = label
    return mapping


def main():
    offers = json.loads(read(API))["items"]
    routes = defaultdict(set)
    for offer in offers:
        url = route(offer["source_url"])
        if offer["transport_type"] == "bus" and url:
            routes[url].add(offer["operator_name"])
    if not routes:
        raise ValueError("No eligible bus routes")
    robots = RobotFileParser()
    robots.parse(read("https://vexere.com/robots.txt").decode().splitlines())
    found = []
    for index, (url, names) in enumerate(sorted(routes.items()), 1):
        if not robots.can_fetch(AGENT, url) or re.search(r"-[12]t", url):
            continue
        time.sleep(max(2, robots.crawl_delay(AGENT) or 0))
        # On network failure leave the last complete catalog in place.
        matches = cards(read(url), url, names)
        found.extend(matches)
        print(index, len(matches), url.rsplit("/", 1)[-1], flush=True)
    write_catalog(offers, found)


def write_catalog(offers, found):
    if not found:
        raise ValueError("No verified images; existing file unchanged")
    # Local evidence may supply missing photos, but not a current rating.
    for archive in (ROOT / "artifacts/ui").glob("vexere-*.html"):
        raw = archive.read_bytes()
        tag = BeautifulSoup(raw, "html.parser").select_one('link[rel="canonical"]')
        url = route(tag.get("href")) if tag else None
        if not url:
            continue
        operators = {
            r["operator_name"] for r in offers if route(r["source_url"]) == url
        }
        for item in cards(raw, url, operators):
            if not any(
                r["route"] == url and r["operator_name"] == item["operator_name"]
                for r in found
            ):
                item.pop("rating", None)
                item.pop("review_count", None)
                item["archived"] = True
                found.append(item)
    mapping = province_mapping()
    destinations = sorted({r["requested_destination"] for r in offers})
    output = {
        "collected_at": datetime.now(timezone.utc).isoformat(),
        "provinces": {d: mapping[d] for d in destinations if d in mapping},
        "items": found,
    }
    temp = OUTPUT.with_suffix(".json.tmp")
    temp.write_text(
        json.dumps(output, ensure_ascii=False, indent=2) + "\n", encoding="utf8"
    )
    temp.replace(OUTPUT)
    print("Matches", len(found), "routes", len({r["route"] for r in found}))


if __name__ == "__main__":
    main()
