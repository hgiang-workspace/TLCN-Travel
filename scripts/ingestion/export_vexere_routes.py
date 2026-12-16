"""Build a separate Explore directory of routes evidenced on public Vexere pages."""

import argparse
import csv
import json
import re
import time
from datetime import datetime, timezone
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.robotparser import RobotFileParser

from bs4 import BeautifulSoup

from scripts.ingestion.export_vexere_media import (
    AGENT,
    API,
    ROOT,
    cards,
    province_mapping,
    read,
    route,
)

SOURCE = ROOT / "ingestion/transport/transport_routes.csv"
PUBLIC = ROOT / "frontend/public"
BUS_PAGES = {
    "Cần Thơ": "can-tho-129t1131",
    "Bến Tre": "ben-tre-129t171",
    "Hải Phòng": "hai-phong-129t1271",
    "Nam Định": "nam-dinh-nam-dinh-129t24451",
    "Ninh Bình": "ninh-binh-ninh-binh-129t24761",
    "Hưng Yên": "hung-yen-129t1311",
    "Lào Cai": "lao-cai-lao-cai-129t24221",
    "Châu Đốc": "chau-doc-an-giang-129t221",
    "Hà Tiên": "ha-tien-kien-giang-129t23691",
    "Đắk Lắk": "dak-lak-129t1161",
    "Sa Đéc": "sa-dec-dong-thap-129t21921",
    "Cam Ranh": "cam-ranh-khanh-hoa-129t23551",
}
TRAINS = {
    "Hà Nội": "ha-noi.29.24",
    "Đà Nẵng": "da-nang.29.15",
    "Nha Trang": "nha-trang-khanh-hoa.29.417",
    "Huế": "hue-thua-thien-hue.29.705",
    "Vinh": "vinh-nghe-an.29.528",
    "Thanh Hóa": "thanh-hoa-thanh-hoa.29.697",
    "Đồng Hới": "dong-hoi-quang-binh.29.568",
    "Phan Thiết": "phan-thiet-binh-thuan.29.159",
    "Ninh Bình": "ninh-binh-ninh-binh.29.534",
    "Nam Định": "nam-dinh-nam-dinh.29.503",
    "Biên Hòa": "ga-bien-hoa-bien-hoa-dong-nai.29.171607",
}
# Airport names must appear in the destination section, never just a search menu.
FLIGHTS = {
    "Rạch Giá": ("rach-gia.29.432", "Rạch Giá"),
    "Cà Mau": ("ca-mau.29.163", "Cà Mau"),
    "Tuy Hòa": ("tuy-hoa-phu-yen.29.566", "Tuy Hòa"),
    "Hà Nội": ("ha-noi.29.24", "Nội Bài"),
    "Hải Phòng": ("hai-phong.29.27", "Cát Bi"),
    "Nha Trang": ("nha-trang-khanh-hoa.29.417", "Cam Ranh"),
    "Đà Lạt": ("da-lat-lam-dong.29.457", "Liên Khương"),
    "Huế": ("hue-thua-thien-hue.29.705", "Phú Bài"),
    "Quy Nhơn": ("quy-nhon-binh-dinh.29.131", "Phù Cát"),
    "Thanh Hóa": ("thanh-hoa.29.56", "Thọ Xuân"),
    "Pleiku": ("pleiku-gia-lai.29.274", "Pleiku"),
    "Vinh": ("vinh-nghe-an.29.528", "Vinh"),
}


def rail_rows(dest, url, soup, raw):
    codes = set()
    station = "Ga " + dest
    for tr in soup.select("tr"):
        cells = [td.get_text(" ", strip=True) for td in tr.select("td")]
        if len(cells) < 3 or not cells[0].endswith("Ga Sài Gòn"):
            continue
        if cells[1].endswith(station) and re.fullmatch(r"[A-Z]+\d+", cells[2]):
            codes.add(cells[2])
    return [
        {
            "destination": dest,
            "url": url,
            "operator": "Tàu " + code,
            "mode": "train",
            "stop": station,
        }
        for code in sorted(codes)
    ]


def flight_rows(dest, url, soup, raw):
    airport = "Sân bay " + FLIGHTS[dest][1]
    if not soup.title or not soup.title.text.startswith(
        f"Vé máy bay Hồ Chí Minh {dest} "
    ):
        return []
    confirmed = "đến " + airport in soup.get_text(" ", strip=True)
    airlines = set()
    for tr in soup.select("tr"):
        cells = [td.get_text(" ", strip=True) for td in tr.select("td")]
        if len(cells) < 3:
            continue
        if re.fullmatch(r"\d{1,2}:\d{2}", cells[0]):
            name = cells[2].split("Đặt vé")[0].strip()
        elif re.search(
            r"\d{2}/\d{2}/\d{4}", cells[2]
        ) and "Ngày rẻ nhất 30 ngày tới" in tr.find_parent("table").get_text(
            " ", strip=True
        ):
            name = cells[0]
        else:
            continue
        if name and len(name) < 60:
            airlines.add(name)
    return [
        {
            "destination": dest,
            "url": url,
            "operator": name,
            "mode": "flight",
            "stop": airport if confirmed else None,
        }
        for name in sorted(airlines)
    ]


def add_airport_evidence(rows):
    """Only use location pairs evidenced by both a direct card and airport code."""
    archive = (
        ROOT
        / "ingestion/transport/data/raw/transport"
        / ("vexere_transport_depart_28-11-2026_20261127T071357022814Z.json")
    )
    if not archive.exists():
        return rows
    codes = {"Hải Phòng": "HPH", "Quy Nhơn": "UIH"}
    seen = {(r["destination"], r["operator"]) for r in rows if r["mode"] == "flight"}
    for item in json.loads(archive.read_text(encoding="utf8")):
        dest = item["destination"]
        if item["transport_type"] != "flight" or dest not in codes:
            continue
        slug, airport = FLIGHTS[dest]
        lines = item["source_card_text"].splitlines()
        stop = "Sân bay " + airport
        if (
            [s for s in lines if s.startswith("Sân bay ")]
            != ["Sân bay Tân Sơn Nhất", stop]
            or "Bay thẳng" not in lines
            or codes[dest] not in lines
        ):
            continue
        for row in rows:
            if row["mode"] == "flight" and row["destination"] == dest:
                row["stop"] = stop
        name = item["operator_name"]
        if not name or name == "Unknown" or (dest, name) in seen:
            continue
        rows.append(
            {
                "destination": dest,
                "operator": name,
                "mode": "flight",
                "url": f"https://vexere.com/vn/ve-may-bay/tu-ho-chi-minh-di-{slug}.vi",
                "stop": stop,
                "archived": True,
                "observed_at": item["collected_at"],
            }
        )
        seen.add((dest, name))
    return rows


def collect(urls, parse):
    policy = RobotFileParser()
    policy.parse(read("https://vexere.com/robots.txt").decode().splitlines())
    matches = []
    for dest, url in urls.items():
        if (
            not url.startswith("https://vexere.com/")
            or urlsplit(url).query
            or not policy.can_fetch(AGENT, url)
            or re.search(r"-[12]t", url)
        ):
            continue
        time.sleep(max(2, policy.crawl_delay(AGENT) or 0))
        try:
            raw = read(url)
        except HTTPError as error:
            if error.code not in (301, 302, 307, 308, 404, 410):
                raise
            print(dest, error.code, flush=True)
            continue
        soup = BeautifulSoup(raw, "html.parser")
        tag = soup.select_one('link[rel="canonical"]')
        if not tag or tag.get("href") != url:
            print(dest, "unconfirmed canonical", flush=True)
            continue
        rows = parse(dest, url, soup, raw)
        print(dest, len(rows), flush=True)
        matches.extend(rows)
    return matches


def bus_rows(dest, url, soup, raw):
    title = soup.title.get_text(strip=True) if soup.title else ""
    pattern = rf"từ (?:Sài Gòn|Hồ Chí Minh) đi {re.escape(dest)}(?= - | \d+ hãng)"
    if not re.search(pattern, title, re.I):
        return []
    names = set()
    for card in soup.select(".ticket"):
        image = card.select_one("img.operator[alt]")
        name = image["alt"].strip() if image else ""
        if name and card.get_text(" ", strip=True).startswith(name):
            names.add(name)
    photos = {p["operator_name"]: p for p in cards(raw, url, names)}
    return [
        {
            "destination": dest,
            "url": url,
            "operator": name,
            "mode": "bus",
            "photo": photos.get(name),
        }
        for name in sorted(names)
    ]


def save(mode, rows, *, merge=False):
    if not rows:
        raise ValueError("No verified routes")
    mapping = province_mapping()
    path = PUBLIC / f"vexere_{mode}.json"
    checked = datetime.now(timezone.utc).isoformat()
    previous = []
    if merge and path.exists():
        old = json.loads(path.read_text(encoding="utf8"))
        keys = {(r["mode"], r["destination"]) for r in rows}
        previous = [
            dict(r, checked_at=r.get("checked_at", old.get("checked_at")))
            for r in old["items"]
            if (r["mode"], r["destination"]) not in keys
        ]
    data = {
        "checked_at": checked,
        "items": previous
        + [
            dict(r, province=mapping[r["destination"]], origin="Hồ Chí Minh")
            for r in rows
        ],
    }
    temp = path.with_suffix(".tmp")
    temp.write_text(
        json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf8"
    )
    temp.replace(path)


def buses():
    known = {route(r["source_url"]) for r in json.loads(read(API))["items"]}
    with SOURCE.open(encoding="utf-8-sig") as stream:
        urls = {
            r["destination"]: r["url"]
            for r in csv.DictReader(stream)
            if r["transport_type"] == "bus" and route(r["url"]) not in known
        }
    urls.update(bus_pages())
    save("bus", collect(urls, bus_rows))


def bus_pages():
    prefix = "https://vexere.com/vi-VN/ve-xe-khach-tu-sai-gon-di-"
    return {dest: prefix + slug + ".html" for dest, slug in BUS_PAGES.items()}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["bus", "rail-air"])
    if parser.parse_args().mode == "bus":
        buses()
    else:
        base = "https://vexere.com/vn/"
        trains = collect(
            {
                d: base + "ve-tau-hoa/tu-ho-chi-minh-di-" + slug + ".vi"
                for d, slug in TRAINS.items()
            },
            rail_rows,
        )
        flights = collect(
            {
                d: base + "ve-may-bay/tu-ho-chi-minh-di-" + slug + ".vi"
                for d, (slug, _) in FLIGHTS.items()
            },
            flight_rows,
        )
        save("rail_air", add_airport_evidence(trains + flights))
