"""Match public Vexere fare tables to existing Explore listings only."""

import argparse
import json
import re
from collections import defaultdict
from datetime import datetime, timezone

from scripts.ingestion.export_vexere_routes import PUBLIC, ROOT, collect


def price(text):
    match = re.search(
        r"(?<![\d.,])(\d{1,3}(?:[.,]\d{3})+|\d{4,})\s*(?:đ|₫|VND)", text, re.I
    )
    return int(re.sub(r"\D", "", match[1])) if match else None


def parse_fares(mode, dest, soup):
    for row in soup.select("tr"):
        cells = [c.get_text(" ", strip=True) for c in row.select("td")]
        if mode == "bus" and len(cells) == 6:
            yield cells[0], price(cells[4])
        elif mode == "train" and len(cells) >= 4:
            if cells[0].endswith("Ga Sài Gòn") and cells[1].endswith("Ga " + dest):
                yield "Tàu " + cells[2], price(cells[3])
        elif mode == "flight" and len(cells) >= 3:
            if re.fullmatch(r"\d{1,2}:\d{2}", cells[0]):
                yield cells[2].split("Đặt vé")[0].strip(), price(cells[1])
            elif re.search(r"\d{2}/\d{2}/\d{4}", cells[2]):
                yield cells[0], price(cells[1])


def key(row):
    return row["mode"], row["destination"], row["operator"]


def published_offers():
    original = json.loads(
        (ROOT / "artifacts/vexere-v4-api.json").read_text(encoding="utf8")
    )
    archive = (
        ROOT
        / "ingestion/transport/data/raw/transport"
        / ("vexere_transport_depart_28-11-2026_20261127T071357022814Z.json")
    )
    raw = json.loads(archive.read_text(encoding="utf8"))
    by_time = {row["collected_at"]: row for row in raw}
    if len(by_time) != len(raw):
        raise ValueError("Ambiguous capture time")
    fallback = []
    for offer in original["items"]:
        fields = (
            "requested_origin",
            "requested_destination",
            "operator_name",
            "transport_type",
            "source_url",
            "price_vnd",
            "departure_date",
            "collected_at_utc",
            "dropoff_raw",
            "pickup_raw",
            "offer_sk",
            "duration_min",
        )
        item = {k: offer[k] for k in fields}
        source = by_time[offer["collected_at_utc"]]
        if (
            source["origin"] != item["requested_origin"]
            or source["destination"] != item["requested_destination"]
            or source["departure_date"]
            != datetime.fromisoformat(item["departure_date"]).strftime("%d-%m-%Y")
            or any(source[k] != item[k] for k in fields[2:6])
        ):
            raise ValueError(f"Offer mismatch: {item['offer_sk']}")
        for field in ("departure_time", "arrival_time", "vehicle_type"):
            item[field] = source.get(field)
        fallback.append(item)
    if not fallback or len({r["offer_sk"] for r in fallback}) != len(fallback):
        raise ValueError("Missing or duplicate offer IDs")
    return fallback


def export():

    listing = []
    for file in ("bus", "rail_air"):
        listing.extend(
            json.loads((PUBLIC / f"vexere_{file}.json").read_text(encoding="utf8"))[
                "items"
            ]
        )
    by_url = defaultdict(list)
    for row in listing:
        by_url[row["url"]].append(row)

    def extract(_, url, soup, raw):
        rows = by_url[url]
        mode, dest, _ = key(rows[0])
        fares = {}
        for operator, amount in parse_fares(mode, dest, soup):
            if amount and amount > 0:
                fares[operator] = min(amount, fares.get(operator, amount))
        return [
            dict(
                mode=mode,
                destination=dest,
                operator=r["operator"],
                url=url,
                price_vnd=fares[r["operator"]],
            )
            for r in rows
            if r["operator"] in fares
        ]

    fares = collect(
        {f"{rs[0]['mode']} {rs[0]['destination']}": u for u, rs in by_url.items()},
        extract,
    )
    if not fares:
        raise ValueError("No matching fares")
    result = {
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "fares": fares,
    }
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--offline", action="store_true", help="Keep existing public fares"
    )
    schedules = published_offers()
    files = {"vexere_departures": {"items": schedules}}
    if not parser.parse_args().offline:
        files["vexere_fares"] = export()
    for filename, result in files.items():
        path = PUBLIC / f"{filename}.json"
        temp = path.with_suffix(".tmp")
        temp.write_text(
            json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf8"
        )
        temp.replace(path)
    print("Offers:", len(schedules))
