"""Validate Maps features against the same province polygons as the blog demo."""

import csv
import io
import json
import re
from collections import Counter, defaultdict
from urllib.parse import urlparse

import shapely
from shapely.geometry import shape


def polygons(directory):
    with (directory / "vietnam-adm1-hdx-2020-crosswalk.csv").open() as stream:
        ids = {
            r["shape_id"]: r["province_id"].split(":")[-1]
            for r in csv.DictReader(stream)
        }
    boundaries = json.loads((directory / "vietnam-adm1-hdx-2020.geojson").read_text())
    result = {
        ids[f["properties"]["shapeID"]]: shape(f["geometry"])
        for f in boundaries["features"]
    }
    shapely.prepare(list(result.values()))
    return result


def normalize(records, boundaries, destinations, valid_images):
    items, aliases = [], defaultdict(set)
    for row in records:
        payload = json.loads(row["payload_json"])
        if "mapping_csv" not in payload:
            items.append(payload)
            continue
        mapping = io.StringIO(payload["mapping_csv"].lstrip("\ufeff"))
        for r in csv.DictReader(mapping):
            if r["entity_type"] == "ATTRACTION":
                key = r["entity_id"], r["province_id"], int(r["destination_id"])
                aliases[key].update(
                    t.strip() for t in r["source_entity_ids"].split("|") if t.strip()
                )
    result = {}
    quality = Counter(observations=len(items))
    for x in sorted(items, key=lambda x: x["crawled_at"]):
        url = urlparse(x["source_url"])
        feature = re.search(r"!1s(0x[0-9a-f]+:0x[0-9a-f]+)", x["source_url"])
        if (
            not feature
            or url.scheme != "https"
            or url.hostname not in {"www.google.com", "google.com", "maps.google.com"}
        ):
            quality["invalid_feature"] += 1
            continue
        pid = x["province_id"]
        lon, lat = x.get("longitude"), x.get("latitude")
        if (
            pid not in boundaries
            or lon is None
            or lat is None
            or not boundaries[pid].covers(shapely.Point(lon, lat))
        ):
            quality["outside_province"] += 1
            continue
        photos = list(
            dict.fromkeys(
                img["path"]
                for img in x.get("images") or []
                if img["path"] in valid_images
            )
        )[:3]
        for ctx in x["contexts"]:
            did = int(ctx["destination_id"])
            if ctx["province_id"] != pid or destinations.get(did) != pid:
                quality["invalid_context"] += 1
                continue
            key = x["entity_id"], pid, did
            if not aliases.get(key):
                quality["missing_mapping"] += 1
                continue
            result[feature[1], *key] = dict(
                google_place_id=feature[1],
                entity_id=x["entity_id"],
                source_entity_ids=sorted(aliases[key]),
                province_id=pid,
                destination_id=did,
                name=x.get("matched_name") or None,
                address=x.get("address") or None,
                latitude=float(lat),
                longitude=float(lon),
                rating=float(x["rating"]) if x.get("rating") is not None else None,
                description=x.get("description") or None,
                images=photos,
                source_url=x["source_url"],
            )
    if not result:
        raise ValueError(
            "No valid attractions. Check the export, geography and source URLs."
        )
    return list(result.values()), dict(quality)
