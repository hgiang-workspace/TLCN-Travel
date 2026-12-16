"""Canonical fields, stable identifiers and explicit manual match decisions."""

import csv
import unicodedata
import uuid
from collections import defaultdict

from travel_intelligence.silver.place_matching import Record, row_pair


def category_key(value):
    return " ".join(unicodedata.normalize("NFC", value or "").split())


def build_records(inputs, provinces, domain_rules):
    domains = {
        category_key(r["normalized_category"]): r["domain_id"]
        for r in domain_rules["rules"]
        if r.get("approval_status") == "approved" and r.get("mapping_state") == "mapped"
    }
    records = []
    for row in inputs["tripadvisor_place"]:
        domain = domains.get(category_key(row["place_type_raw"]))
        category = {
            "food_dining": "food_and_drink",
            "accommodation": "accommodation",
        }.get(domain)
        kind = category or {
            "transportation": "service",
            "destination": "attraction",
        }.get(domain)
        records.append(
            Record(
                "tripadvisor",
                row["place_id"],
                (row["name"],),
                row["province_id"],
                category=category,
                kind=kind,
            )
        )
    for row in inputs["foody_places"]:
        records.append(
            Record(
                "foody",
                row["place_id"],
                (row["name"],),
                row["province_id"],
                row["address"],
                row["latitude"],
                row["longitude"],
                category="food_and_drink",
                kind="food_and_drink",
            )
        )
    for row in inputs.get("booking_place", []):
        records.append(
            Record(
                "booking",
                row["place_id"],
                (row["name"],),
                row["province_id"]
                if row["province_method"] == "address_matched"
                else None,
                row["address"],
                category="accommodation",
                kind="accommodation",
            )
        )
    for row in inputs["osm_place"]:
        key = f"{row['osm_type']}:{row['osm_id']}"
        names = [row.get(column) for column in ("name_vi", "name", "name_en")]
        for column in ("alt_name", "official_name", "short_name"):
            names.extend((row.get(column) or "").split(";"))
        records.append(
            Record(
                "osm",
                key,
                tuple(names),
                provinces.get((row["osm_type"], row["osm_id"])),
                row["address"],
                row["latitude"],
                row["longitude"],
                row["category"],
                row["subcategory"],
                row["category"],
                row["geometry"],
            )
        )
    if len({r.identity for r in records}) != len(records):
        raise ValueError("Duplicate source identity; refusing canonical write")
    return sorted(records, key=lambda r: r.identity)


def manual_decisions(previous, path=None):
    decisions = {
        row_pair(r): {
            "status": r["status"],
            "reason": r["reason"],
            "decision_method": "manual",
        }
        for r in previous
        if r["decision_method"] == "manual"
    }
    if path:
        with open(path, encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                pair = tuple(sorted(row_pair(row)))
                if pair[0] == pair[1] or row["status"] not in ("accepted", "rejected"):
                    raise ValueError(f"Invalid manual decision: {row}")
                if not row["reason"].strip():
                    raise ValueError("Manual decisions require a reason")
                decisions[pair] = {
                    "status": row["status"],
                    "reason": row["reason"].strip(),
                    "decision_method": "manual",
                }
    return decisions


def preferred(record, order):
    return order.index(record.source), record.key


def prune_removed_osm(previous, removed):
    """Drop only source identities certified by OSM's committed name policy."""
    if any(source != "osm" for source, _ in removed):
        raise ValueError("Name-policy cleanup may only remove OSM sources")
    if not removed:
        return previous, {
            "removed_source_records": 0,
            "removed_places": 0,
            "removed_candidates": 0,
        }
    places = {p["place_id"]: p for p in previous["place"]}
    if len(places) != len(previous["place"]):
        raise ValueError("Duplicate previous canonical place_id")

    def target(key):
        seen = set()
        while True:
            if key not in places or key in seen:
                raise ValueError("Invalid previous canonical redirect")
            seen.add(key)
            parent = places[key]["merged_into_place_id"]
            if parent is None:
                return key
            key = parent

    members = defaultdict(set)
    keys = [(r["source"], r["source_key"]) for r in previous["place_source_mapping"]]
    if len(keys) != len(set(keys)):
        raise ValueError("Duplicate previous source mapping")
    for row in previous["place_source_mapping"]:
        identity = row["source"], row["source_key"]
        if row["place_id"] not in places and identity in removed:
            continue
        members[target(row["place_id"])].add(identity)
    empty = {key for key, sources in members.items() if sources <= removed}
    discarded = {key for key in places if target(key) in empty}
    result = {
        "place": [p for p in previous["place"] if p["place_id"] not in discarded],
        "place_source_mapping": [
            r
            for r in previous["place_source_mapping"]
            if (r["source"], r["source_key"]) not in removed
        ],
        "place_match_candidate": [
            r
            for r in previous["place_match_candidate"]
            if not (set(row_pair(r)) & removed)
        ],
    }
    stats = {
        "removed_source_records": len(previous["place_source_mapping"])
        - len(result["place_source_mapping"]),
        "removed_places": len(discarded),
        "removed_candidates": len(previous["place_match_candidate"])
        - len(result["place_match_candidate"]),
    }
    return result, stats


def assign_ids(groups, previous_places, previous_mapping, rules):
    by_id = groups.records
    components = {root: sorted(members) for root, members in groups.members.items()}
    previous = {p["place_id"]: p for p in previous_places}
    if len(previous) != len(previous_places):
        raise ValueError("Duplicate previous canonical place_id")
    redirects = {
        key: p["merged_into_place_id"]
        for key, p in previous.items()
        if p["merged_into_place_id"]
    }

    def active(key):
        seen = set()
        while key in redirects:
            if key in seen:
                raise ValueError("Canonical redirect cycle")
            seen.add(key)
            key = redirects[key]
        if key not in previous:
            raise ValueError(f"Dangling canonical redirect: {key}")
        return key

    old_members = defaultdict(set)
    seen_sources = set()
    for row in previous_mapping:
        identity = row["source"], row["source_key"]
        if identity in seen_sources or identity not in by_id:
            raise ValueError(f"Duplicate or disappeared source identity: {identity}")
        seen_sources.add(identity)
        old_members[active(row["place_id"])].add(identity)
    reservations = defaultdict(list)
    for old_id, members in old_members.items():
        anchor = min(
            members, key=lambda key: preferred(by_id[key], rules["source_priority"])
        )
        reservations[groups.root(anchor)].append(old_id)
    identifiers = {}
    aliases = dict(redirects)
    for root, options in sorted(reservations.items()):

        def old_priority(old_id):
            return min(
                preferred(by_id[key], rules["source_priority"])
                for key in old_members[old_id]
            )

        chosen = min(options, key=lambda key: (old_priority(key), key))
        identifiers[root] = chosen
        for old_id in options:
            if old_id != chosen:
                aliases[old_id] = chosen
    used_ids = set(identifiers.values())
    for root, members in sorted(components.items()):
        chosen = identifiers.get(root)
        if chosen is None:
            anchor = min(
                members, key=lambda key: preferred(by_id[key], rules["source_priority"])
            )
            seed = "travel:place:" + ":".join(anchor)
            chosen = str(uuid.uuid5(uuid.NAMESPACE_URL, seed))
            attempt = 0
            while chosen in used_ids:
                attempt += 1
                chosen = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{seed}:split:{attempt}"))
            used_ids.add(chosen)
        identifiers[root] = chosen
        aliases.pop(chosen, None)
    if len(set(identifiers.values())) != len(identifiers):
        raise ValueError("Canonical identifier collision while splitting groups")
    active_ids = set(identifiers.values())
    for key, place in previous.items():
        if key not in active_ids and key not in aliases:
            raise ValueError(
                f"Previous active place has no sources: {place['place_id']}"
            )
    for key in list(aliases):
        seen = {key}
        value = aliases[key]
        while value in aliases:
            if value in seen:
                raise ValueError("Canonical alias cycle")
            seen.add(value)
            value = aliases[value]
        if value not in active_ids:
            raise ValueError("Canonical alias does not resolve to an active place")
        aliases[key] = value
    return identifiers, aliases


def resolve(groups, candidates, previous_places, previous_mapping, rules):
    identifiers, aliases = assign_ids(groups, previous_places, previous_mapping, rules)
    previous = {p["place_id"]: p for p in previous_places}
    incident = defaultdict(list)
    for row in candidates:
        if row["status"] == "accepted":
            for identity in row_pair(row):
                incident[identity].append(row)
    places, mapping = [], []
    for root, identities in sorted(groups.members.items()):
        records = [groups.records[key] for key in sorted(identities)]
        place_id = identifiers[root]

        def first(field, order):
            return next(
                (
                    getattr(r, field)
                    for r in sorted(records, key=lambda r: preferred(r, order))
                    if getattr(r, field) is not None
                ),
                None,
            )

        category = first("category", rules["source_priority"])
        name_order = (
            rules["food_name_priority"]
            if category == "food_and_drink"
            else rules["source_priority"]
        )
        name = next(
            (
                r.names[0]
                for r in sorted(records, key=lambda r: preferred(r, name_order))
                if r.names
            ),
            None,
        )
        coordinate = next(
            (
                r
                for r in sorted(
                    records, key=lambda r: preferred(r, rules["coordinate_priority"])
                )
                if r.latitude is not None
            ),
            None,
        )
        geometries = [r for r in records if r.shape is not None]
        geometries.sort(
            key=lambda r: (
                r.shape.geom_type not in ("Polygon", "MultiPolygon"),
                r.identity,
            )
        )
        subcategory = next(
            (
                r.subcategory
                for r in records
                if r.subcategory and r.category == category
            ),
            None,
        )
        places.append(
            {
                "place_id": place_id,
                "name": name,
                "category": category,
                "subcategory": subcategory,
                "province_id": first("province_id", rules["source_priority"]),
                "latitude": coordinate.latitude if coordinate else None,
                "longitude": coordinate.longitude if coordinate else None,
                "address": first("address", rules["address_priority"]),
                "geometry": geometries[0].geometry if geometries else None,
                "merged_into_place_id": None,
            }
        )
        for record in records:
            edges = sorted(
                incident[record.identity], key=lambda r: (-r["name_score"], row_pair(r))
            )
            mapping.append(
                {
                    "source": record.source,
                    "source_key": record.key,
                    "place_id": place_id,
                    "match_method": "|".join(
                        sorted(
                            {
                                r["reason"]
                                if r["decision_method"] == "rule"
                                else "manual"
                                for r in edges
                            }
                        )
                    )
                    if edges
                    else "source_only",
                    "match_score": edges[0]["name_score"] if edges else None,
                }
            )
    for old_id, target in sorted(aliases.items()):
        places.append({**previous[old_id], "merged_into_place_id": target})
    if len(mapping) != len(groups.records):
        raise ValueError("Incomplete source mapping")
    return sorted(places, key=lambda p: p["place_id"]), sorted(
        mapping, key=lambda m: (m["source"], m["source_key"])
    )
