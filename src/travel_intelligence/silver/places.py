"""Business-only places and reviews from the existing Bronze payloads."""

import json
import math
import re
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal, InvalidOperation
from urllib.parse import urlsplit

from travel_intelligence.ingestion.tiktok_geography import (
    bronze_geography,
    load_geography,
)
from travel_intelligence.silver.normalization import _id
from travel_intelligence.silver.province import _lookup_key, load_province_rules

TABLES = {
    "tripadvisor": ("tripadvisor_place", "tripadvisor_review"),
    "foody": ("foody_places",),
    "tiktok": ("tiktok_videos", "tiktok_comments"),
    "booking": ("booking_place",),
}


def text(value):
    return value.strip() or None if isinstance(value, str) else None


def number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        return None
    result = float(value)
    return result if math.isfinite(result) else None


def rating(value, scale, quality):
    result = number(value)
    if result is not None and not 0 <= result <= scale:
        quality["invalid_ratings"] += 1
        return None
    return result


def price(value, quality):
    if number(value) is None:
        return None
    try:
        result = Decimal(str(value)).quantize(Decimal("0.01"))
        if not 0 <= result < Decimal("10000000000000000"):
            raise ValueError("out of DECIMAL(18,2) range")
        return result
    except (InvalidOperation, ValueError):
        quality["invalid_prices"] += 1
        return None


def geography(payload, provinces, destinations):
    if "province_id" not in payload or "destination_id" not in payload:
        raise ValueError(
            "Bronze payload lacks geography IDs; select the enriched batch"
        )
    province = payload["province_id"]
    destination = payload["destination_id"]
    if province is not None and (
        not isinstance(province, str) or province not in provinces
    ):
        raise ValueError(f"Unknown province_id: {province!r}")
    if destination is not None and (
        type(destination) is not int or destination not in destinations
    ):
        raise ValueError(f"Unknown destination_id: {destination!r}")
    if destination is not None and destinations[destination] != province:
        raise ValueError(f"Destination/province conflict: {destination}, {province}")
    return province, destination


def normalize(
    records, source, provinces, destinations, *, booking_catalog=None, stay_context=None
):
    if source == "booking":
        return normalize_booking(records, booking_catalog, stay_context)
    if source == "tiktok":
        return normalize_tiktok(records, provinces, destinations)
    tables = {name: [] for name in TABLES[source]}
    quality = Counter()
    seen = set()
    input_rows = 0
    nested_reviews = 0
    for raw in records:
        input_rows += 1
        if raw["source_id"] != source or raw["record_type"] != (
            "place" if source == "tripadvisor" else "restaurant"
        ):
            raise ValueError("Unexpected Bronze source or record_type")
        payload = json.loads(raw["payload_json"])
        if not isinstance(payload, dict):
            raise ValueError("Bronze payload must be an object")
        url = text(raw.get("source_uri")) or text(payload.get("source_url"))
        if not url or urlsplit(url).scheme not in {"http", "https"}:
            raise ValueError("Place source_url is missing or invalid")
        identity = _id("silver-place-v2", source, url)
        if identity in seen:
            raise ValueError(
                f"Repeated source URL; select non-overlapping inputs: {url}"
            )
        seen.add(identity)
        province, destination = geography(payload, provinces, destinations)
        quality["missing_province"] += province is None
        quality["missing_destination"] += destination is None
        row = {
            "place_id": identity,
            "source_url": url,
            "name": text(payload.get("entity_name", payload.get("name"))),
            "place_type_raw": text(payload.get("entity_type")),
            "province_id": province,
            "destination_id": destination,
            "province_raw": text(payload.get("province")),
            "rating": rating(
                payload.get("rating")
                if source == "tripadvisor"
                else payload.get("rating_avg"),
                5 if source == "tripadvisor" else 10,
                quality,
            ),
        }
        quality["missing_name"] += row["name"] is None
        if source == "tripadvisor":
            tables["tripadvisor_place"].append(row)
            reviews = payload.get("reviews") or []
            if not isinstance(reviews, list):
                raise ValueError("Bronze reviews must be a list")
            occurrences = Counter()
            for review in reviews:
                if not isinstance(review, dict):
                    raise ValueError("Bronze review must be an object")
                title = text(review.get("key_review"))
                content = text(review.get("detail_review"))
                occurrences[(title, content)] += 1
                tables["tripadvisor_review"].append(
                    {
                        "review_id": _id(
                            "tripadvisor-review",
                            identity,
                            json.dumps([title, content], ensure_ascii=False),
                            occurrences[(title, content)],
                        ),
                        "place_id": identity,
                        "title": title,
                        "content": content,
                    }
                )
                quality["missing_review_content"] += content is None
            nested_reviews += len(reviews)
        else:
            latitude, longitude = number(payload.get("lat")), number(payload.get("lng"))
            if (
                latitude is None
                or longitude is None
                or not -90 <= latitude <= 90
                or not -180 <= longitude <= 180
            ):
                latitude, longitude = None, None
                quality["missing_or_invalid_coordinates"] += 1
            low, high = (
                price(payload.get("price_min"), quality),
                price(payload.get("price_max"), quality),
            )
            if low is not None and high is not None and low > high:
                low, high = None, None
                quality["invalid_price_ranges"] += 1
            count = payload.get("review_count")
            if type(count) is not int or not 0 <= count <= 2**63 - 1:
                count = None
                quality["missing_or_invalid_review_count"] += 1
            tables["foody_places"].append(
                {
                    **row,
                    "city_raw": text(payload.get("city")),
                    "district": text(payload.get("district")),
                    "address": text(payload.get("address")),
                    "latitude": latitude,
                    "longitude": longitude,
                    **{
                        f"rating_{aspect}": rating(
                            payload.get(f"rating_{aspect}"), 10, quality
                        )
                        for aspect in ("quality", "price", "service", "location")
                    },
                    "source_review_count": count,
                    "price_min": low,
                    "price_max": high,
                    "open_time": text(payload.get("open_time")),
                    "close_time": text(payload.get("close_time")),
                }
            )
    if not input_rows:
        raise ValueError("Bronze input is empty")
    for table, rows in tables.items():
        key = "review_id" if table.endswith("review") else "place_id"
        if len({row[key] for row in rows}) != len(rows):
            raise ValueError(f"Duplicate {key} in {table}")
    return tables, {
        "input_rows": input_rows,
        "nested_reviews": nested_reviews,
        "quality": dict(quality),
    }


def normalize_tiktok(records, provinces, destinations):
    tables = {name: [] for name in TABLES["tiktok"]}
    catalog = load_geography()
    seen_videos, seen_comments = set(), set()
    quality = Counter()
    nested = 0
    for raw in records:
        if (
            raw["source_id"] != "tiktok"
            or raw["record_type"] != "reviewed_video_snapshot"
        ):
            raise ValueError("Expected a complete reviewed TikTok Bronze snapshot")
        payload = json.loads(raw["payload_json"])
        video = payload["video"]
        identifier = video.get("video_id")
        if (
            video.get("platform") != "tiktok"
            or not isinstance(identifier, str)
            or not identifier.isascii()
            or not identifier.isdigit()
        ):
            raise ValueError("TikTok video_id must be a source ID string")
        if identifier in seen_videos:
            raise ValueError(f"Duplicate TikTok video_id: {identifier}")
        url = text(video.get("video_url"))
        parsed = urlsplit(url or "")
        if (
            parsed.scheme != "https"
            or not (
                parsed.hostname == "tiktok.com"
                or (parsed.hostname or "").endswith(".tiktok.com")
            )
            or parsed.path.rstrip("/").rsplit("/video/", 1)[-1] != identifier
        ):
            raise ValueError(f"TikTok source URL does not identify video {identifier}")
        if (
            raw["source_record_id"] != f"tiktok:video:{identifier}"
            or raw["source_uri"] != url
        ):
            raise ValueError("TikTok Bronze envelope differs from its video")
        links = payload["associations"]
        if not links or any(link.get("video_id") != identifier for link in links):
            raise ValueError("TikTok search association has no matching video")
        if any(
            link.get("province_role") != "search_target_not_verified_video_location"
            for link in links
        ):
            raise ValueError("TikTok geographic IDs must retain the search-target role")
        ids = bronze_geography(links, payload["source_metadata"], catalog)
        if any(
            name not in ids or payload.get(name) != ids[name]
            for name in ("province_id", "destination_id")
        ):
            raise ValueError("TikTok root geography differs from its associations")
        province, destination = geography(payload, provinces, destinations)
        description = video.get("description")
        if description is not None and not isinstance(description, str):
            raise ValueError("TikTok description must be text or NULL")
        tables["tiktok_videos"].append(
            {
                "video_id": identifier,
                "source_url": url,
                "description": description,
                "province_id": province,
                "destination_id": destination,
            }
        )
        quality["missing_description"] += not bool(text(description))
        quality["missing_province"] += province is None
        quality["missing_destination"] += destination is None
        seen_videos.add(identifier)
        comments = payload["comments"]
        if not isinstance(comments, list):
            raise ValueError("TikTok comments must be an array")
        for comment in comments:
            if (
                comment.get("video_id") != identifier
                or comment.get("platform") != "tiktok"
            ):
                raise ValueError("TikTok comment does not belong to its video")
            key, content = text(comment.get("comment_key")), comment.get("text")
            if not key or not isinstance(content, str) or not content.strip():
                raise ValueError("TikTok comment key and nonempty content are required")
            cid = _id("tiktok-comment", identifier, key)
            if cid in seen_comments:
                raise ValueError("Duplicate TikTok comment identity")
            seen_comments.add(cid)
            tables["tiktok_comments"].append(
                {
                    "comment_id": cid,
                    "video_id": identifier,
                    "content": content,
                }
            )
        nested += len(comments)
    if not seen_videos:
        raise ValueError("TikTok Bronze snapshot is empty")
    return tables, {
        "input_rows": len(seen_videos),
        "nested_comments": nested,
        "quality": dict(quality),
    }


def booking_geo_index(catalog):
    province_rows, destination_rows = catalog
    names = defaultdict(set)
    province_names = {r["province_id"]: _lookup_key(r["name"]) for r in province_rows}
    destinations, primary = {}, defaultdict(set)
    for row in destination_rows:
        did, pid = row["destination_id"], row["province_id"]
        destinations[did] = row
        names[_lookup_key(row["name"])].add(pid)
        if _lookup_key(row["name"]) == province_names.get(pid):
            primary[pid].add(did)
    for row in province_rows:
        names[_lookup_key(row["name"])].add(row["province_id"])
    aliases = load_province_rules().lookup
    for alias, canonical in aliases.items():
        if _lookup_key(canonical) in names:
            names[alias].update(names[_lookup_key(canonical)])
    destination_names = defaultdict(set)
    for did, row in destinations.items():
        destination_names[_lookup_key(row["name"])].add(did)
    for alias, canonical in aliases.items():
        destination_names[alias].update(destination_names[_lookup_key(canonical)])
    pattern = re.compile(
        r"\b(?:tinh|thanh pho|tp) ("
        + "|".join(re.escape(n) for n in sorted(names, key=len, reverse=True))
        + r")(?: \d{4,6})?$"
    )
    return names, destination_names, destinations, province_names, primary, pattern


def booking_address_geography(address, index):
    names, destination_names, destinations, province_names, primary, pattern = index
    found = set()
    for part in re.split(r"[,;\n]", address or ""):
        key = _lookup_key(part)
        key = re.sub(r" (?:viet nam|vietnam)$", "", key)
        key = re.sub(r"^\d{4,6} | \d{4,6}$", "", key)
        direct = re.sub(r"^(?:tinh|thanh pho|tp) ", "", key)
        direct = re.sub(r" (?:province|city)$", "", direct)
        if direct in names:
            found.add(direct)
        match = pattern.search(key)
        if match:
            found.add(match[1])
    pids = {pid for key in found for pid in names[key]}
    if len(pids) != 1:
        return None, None, "conflict" if pids else "unresolved"
    pid = next(iter(pids))
    specific = {
        did
        for key in found
        for did in destination_names[key]
        if destinations[did]["province_id"] == pid
        and destinations[did]["destination_type"] in {"city", "town", "island"}
        and _lookup_key(destinations[did]["name"]) != province_names[pid]
    }
    choices = specific or primary[pid]
    did = next(iter(choices)) if len(choices) == 1 else None
    return pid, did, "address_matched"


def normalize_booking(records, catalog, stay_context):
    from travel_intelligence.ingestion.booking import canonical_property_url

    if not catalog or not stay_context:
        raise ValueError("Booking needs pinned geography and a configured stay_context")
    index = booking_geo_index(catalog)
    groups, seen, quality = defaultdict(list), set(), Counter()
    for raw in records:
        if (
            raw["source_id"] != "booking"
            or raw["record_type"] != "property_observation"
        ):
            raise ValueError("Expected Booking property_observation Bronze")
        if raw["source_record_id"] in seen:
            raise ValueError(
                "Overlapping Booking snapshots; select one batch per input file"
            )
        seen.add(raw["source_record_id"])
        payload = json.loads(raw["payload_json"])
        if payload["stay"] != stay_context:
            raise ValueError("Booking stay differs from configured price context")
        if (
            payload.get("province_role")
            != "search_target_not_verified_property_location"
        ):
            raise ValueError("Booking Bronze must retain its search-scope provenance")
        url = canonical_property_url(payload["canonical_url"])
        if payload["canonical_url"] != url or raw["source_uri"] != url:
            raise ValueError("Booking canonical URL differs from its envelope")
        timestamp = datetime.fromisoformat(payload["scraped_at"])
        if timestamp.utcoffset() is None:
            raise ValueError("Booking scraped_at needs a timezone")
        value = payload.get("price_vnd")
        if value is not None and (
            type(value) is not int or not 0 <= value <= 2**63 - 1
        ):
            raise ValueError("Invalid Booking price_vnd")
        groups[url].append((timestamp, payload))
    if not seen:
        raise ValueError("Booking Bronze input is empty")
    rows = []
    for url, observations in sorted(groups.items()):
        observations.sort(
            key=lambda item: (item[0], item[1]["record_id"]), reverse=True
        )

        def latest(field):
            for _, payload in observations:
                value = (
                    text(payload.get(field))
                    if field in {"entity_name", "address"}
                    else payload.get(field)
                )
                if value is not None:
                    return value
            return None

        name, address = latest("entity_name"), latest("address")
        pid, did, method = booking_address_geography(address, index)
        observed = [
            booking_address_geography(p.get("address"), index) for _, p in observations
        ]
        if (
            any(m == "conflict" for _, _, m in observed)
            or len({p for p, _, _ in observed if p}) > 1
        ):
            pid, did, method = None, None, "conflict"
        value = rating(latest("rating"), 10, quality)
        rows.append(
            {
                "place_id": _id("silver-place-v2", "booking", url),
                "source_url": url,
                "name": name,
                "province_id": pid,
                "destination_id": did,
                "address": address,
                "rating": value,
                "province_method": method,
                "price_vnd": latest("price_vnd"),
            }
        )
        quality["missing_name"] += name is None
        quality["missing_address"] += address is None
        quality["missing_rating"] += value is None
        quality["missing_price"] += latest("price_vnd") is None
        quality["province_" + method] += 1
    return {"booking_place": rows}, {
        "input_rows": len(seen),
        "observations_collapsed": len(seen) - len(rows),
        "stay_context": stay_context,
        "quality": dict(quality),
    }
