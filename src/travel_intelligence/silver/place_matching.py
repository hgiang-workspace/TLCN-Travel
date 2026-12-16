"""Indexed, explainable place matching. Scores are similarities, not probabilities."""

import math
import re
import unicodedata
from collections import defaultdict
from dataclasses import dataclass, field
from difflib import SequenceMatcher
from functools import lru_cache

import numpy as np
import shapely
from shapely.geometry import Point, box


def normalize_text(value):
    value = unicodedata.normalize("NFKD", str(value or ""))
    value = "".join(c for c in value if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", " ", value.lower().replace("đ", "d")).strip()


@lru_cache(maxsize=20_000)
def character_masks(value):
    masks = {}
    for index, char in enumerate(value):
        masks[char] = masks.get(char, 0) | (1 << index)
    return masks


def name_upper_bound(left, right):
    """Matching blocks cannot exceed the longest common subsequence."""
    if not left or not right:
        return 0.0
    state = 0
    masks = character_masks(right)
    for char in left:
        union = state | masks.get(char, 0)
        state = union & ~(union - ((state << 1) | 1))
    return 200 * state.bit_count() / (len(left) + len(right))


@lru_cache(maxsize=100_000)
def name_ratio(left, right):
    if not left or not right:
        return 0.0
    if left == right:
        return 100.0
    a = SequenceMatcher(None, left, right, autojunk=False)
    if a.quick_ratio() < 0.01:
        return 0.0
    # SequenceMatcher may depend on argument order; use a symmetric definition.
    return 100 * max(
        a.ratio(), SequenceMatcher(None, right, left, autojunk=False).ratio()
    )


def distance_m(left, right):
    if left.latitude is None or right.latitude is None:
        return None
    y1, y2 = math.radians(left.latitude), math.radians(right.latitude)
    dy = y2 - y1
    dx = math.radians(right.longitude - left.longitude)
    value = math.sin(dy / 2) ** 2 + math.cos(y1) * math.cos(y2) * math.sin(dx / 2) ** 2
    return 12_742_017.6 * math.asin(math.sqrt(min(1.0, value)))


@dataclass
class Record:
    source: str
    key: str
    names: tuple
    province_id: str | None = None
    address: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    category: str | None = None
    subcategory: str | None = None
    kind: str | None = None
    geometry: bytes | None = None
    name_keys: tuple = field(init=False)
    address_key: str = field(init=False)
    shape: object = field(init=False, default=None, repr=False)

    def __post_init__(self):
        self.names = tuple(
            dict.fromkeys(n.strip() for n in self.names if n and n.strip())
        )
        self.address = (self.address.strip() or None) if self.address else None
        self.name_keys = tuple(
            dict.fromkeys(filter(None, map(normalize_text, self.names)))
        )
        self.address_key = normalize_text(self.address)
        if not self.key:
            raise ValueError("Empty source key")
        if (
            self.latitude is None
            or self.longitude is None
            or not math.isfinite(self.latitude)
            or not math.isfinite(self.longitude)
            or not -90 <= self.latitude <= 90
            or not -180 <= self.longitude <= 180
        ):
            self.latitude = self.longitude = None
        if self.geometry:
            self.geometry = bytes(self.geometry)
            try:
                shape = shapely.from_wkb(self.geometry)
                if not shape.is_empty and shape.is_valid:
                    shapely.prepare(shape)
                    self.shape = shape
            except (ValueError, shapely.errors.GEOSException):
                pass

    @property
    def identity(self):
        return self.source, self.key


def pair_key(left, right):
    return tuple(sorted((left.identity, right.identity)))


def row_pair(row):
    return (
        (row["left_source"], row["left_key"]),
        (row["right_source"], row["right_key"]),
    )


def specific_address(record, rules):
    key = record.address_key
    return bool(
        len(key.split()) >= rules["address_min_words"]
        and re.search(rules["address_detail_pattern"], key)
    )


def assess(left, right, rules, name_score=None):
    score = (
        name_score
        if name_score is not None
        else max(
            (name_ratio(a, b) for a in left.name_keys for b in right.name_keys),
            default=0.0,
        )
    )
    distance = distance_m(left, right)
    address = None
    if specific_address(left, rules) and specific_address(right, rules):
        address = 100.0 if left.address_key == right.address_key else 0.0
    relation = None
    for area, point in ((left, right), (right, left)):
        if (
            area.shape is not None
            and area.shape.geom_type in ("Polygon", "MultiPolygon")
            and point.latitude is not None
            and area.shape.covers(Point(point.longitude, point.latitude))
        ):
            relation = "point_in_polygon"
    same_province = (
        left.province_id is not None and left.province_id == right.province_id
    )
    methods = []
    if same_province and score >= rules["name_threshold"]:
        methods.append("name_province")
    if address == 100:
        methods.append("exact_address")
    if distance is not None and distance <= rules["coordinate_tolerance_m"]:
        methods.append("same_coordinates")
    conflicts = []
    if left.province_id and right.province_id and left.province_id != right.province_id:
        conflicts.append("province_conflict")
    compatible = None
    if left.kind and right.kind:
        compatible = left.kind == right.kind
        if not compatible:
            conflicts.append("type_conflict")
    if (
        left.source == right.source == "osm"
        and left.subcategory
        and right.subcategory
        and left.subcategory != right.subcategory
    ):
        conflicts.append("osm_subtype_conflict")
    if (
        distance is not None
        and distance > rules["maximum_name_distance_m"]
        and not relation
    ):
        conflicts.append("location_conflict")
    if left.name_keys and right.name_keys:
        numbers_a = set(re.findall(r"\b\d+\b", left.name_keys[0]))
        numbers_b = set(re.findall(r"\b\d+\b", right.name_keys[0]))
        if numbers_a and numbers_b and numbers_a != numbers_b:
            conflicts.append("name_number_conflict")
    if address == 0 and left.address_key and right.address_key:
        a = re.match(r"^(\d+[a-z0-9/-]*) (.*)$", left.address_key)
        b = re.match(r"^(\d+[a-z0-9/-]*) (.*)$", right.address_key)
        if a and b and a[1] != b[1] and a[2] == b[2]:
            conflicts.append("house_number_conflict")
    generic = set(rules["generic_names"])
    if methods == ["name_province"] and (
        set(left.name_keys) <= generic or set(right.name_keys) <= generic
    ):
        conflicts.append("generic_name")
    return {
        "name_score": float(score),
        "distance_m": distance,
        "address_score": address,
        "type_compatible": compatible,
        "geometry_relation": relation,
        "methods": methods,
        "conflicts": conflicts,
    }


class NameIndex:
    def __init__(self, records, rules):
        grouped = defaultdict(list)
        self.by_province = {}
        self.row_indices = defaultdict(list)
        self.threshold = rules["name_threshold"] / 100
        for record in records:
            if record.province_id:
                for name in record.name_keys:
                    grouped[record.province_id].append((record, name))
        for province, entries in grouped.items():
            for index, (record, _) in enumerate(entries):
                self.row_indices[record.identity].append(index)
            self.by_province[province] = (
                entries,
                np.array([len(name) for _, name in entries]),
                np.array([self.counts(name) for _, name in entries], dtype=np.int32),
            )

    @staticmethod
    def counts(name):
        return np.bincount(
            np.frombuffer(name.encode("ascii"), dtype=np.uint8), minlength=128
        )

    def query(self, record, after=None, targets=None):
        result = {}
        if not record.name_keys:
            return result.values()
        group = self.by_province.get(record.province_id)
        if group is None:
            return result.values()
        entries, lengths, counts = group
        if targets is not None:
            selected = [
                index
                for target in targets
                if target.province_id == record.province_id
                and (after is None or target.identity > after)
                for index in self.row_indices[target.identity]
            ]
            if not selected:
                return result.values()
            entries = [entries[index] for index in selected]
            lengths, counts = lengths[selected], counts[selected]
        threshold = self.threshold
        for name in record.name_keys:
            # Character intersection is exactly SequenceMatcher.quick_ratio's
            # upper bound; compute it in bulk without changing the final score.
            overlap = np.minimum(counts, self.counts(name)).sum(axis=1)
            possible = 2 * overlap + 1e-9 >= threshold * (lengths + len(name))
            for index in np.flatnonzero(possible):
                target, other = entries[int(index)]
                if target.identity == record.identity:
                    continue
                if after is not None and target.identity <= after:
                    continue
                if name_upper_bound(name, other) + 1e-9 < threshold * 100:
                    continue
                score = name_ratio(name, other)
                if score + 1e-9 >= threshold * 100:
                    previous = result.get(target.identity)
                    if previous is None or score > previous[1]:
                        result[target.identity] = (target, score)
        return result.values()


class SpatialIndex:
    def __init__(self, records):
        self.records = [r for r in records if r.latitude is not None]
        self.points = shapely.STRtree(
            [Point(r.longitude, r.latitude) for r in self.records]
        )
        self.areas = [
            r
            for r in records
            if r.shape is not None and r.shape.geom_type in ("Polygon", "MultiPolygon")
        ]
        self.polygons = shapely.STRtree([r.shape for r in self.areas])

    def query(self, record, radius):
        if record.latitude is None:
            return []
        dy = radius / 110_000
        dx = dy / max(0.01, math.cos(math.radians(record.latitude)))
        bounds = box(
            record.longitude - dx,
            record.latitude - dy,
            record.longitude + dx,
            record.latitude + dy,
        )
        hits = {
            self.records[int(i)].identity: self.records[int(i)]
            for i in self.points.query(bounds)
        }
        point = Point(record.longitude, record.latitude)
        for i in self.polygons.query(point):
            area = self.areas[int(i)]
            if area.shape.covers(point):
                hits[area.identity] = area
        if record.shape is not None and record.shape.geom_type in (
            "Polygon",
            "MultiPolygon",
        ):
            for i in self.points.query(record.shape.envelope):
                target = self.records[int(i)]
                if record.shape.covers(Point(target.longitude, target.latitude)):
                    hits[target.identity] = target
        return hits.values()


def generate_candidates(records, rules, manual, progress=None):
    progress = progress or (lambda _: None)
    preferred = [r for r in records if r.source != "osm"]
    osm = [r for r in records if r.source == "osm"]
    by_id = {r.identity: r for r in records}
    rows = {}

    def consider(left, right, score=None):
        if left.identity == right.identity:
            return
        key = pair_key(left, right)
        if key in rows:
            return
        left, right = by_id[key[0]], by_id[key[1]]
        if score is None and key not in manual:
            distance = distance_m(left, right)
            close = distance is not None and distance <= rules["coordinate_tolerance_m"]
            exact_address = (
                left.address_key == right.address_key
                and specific_address(left, rules)
                and specific_address(right, rules)
            )
            if not close and not exact_address:
                if not left.province_id or left.province_id != right.province_id:
                    return
                if not any(
                    SequenceMatcher(None, a, b, autojunk=False).quick_ratio() * 100
                    + 1e-9
                    >= rules["name_threshold"]
                    and name_upper_bound(a, b) + 1e-9 >= rules["name_threshold"]
                    for a in left.name_keys
                    for b in right.name_keys
                ):
                    return
        evidence = assess(left, right, rules, score)
        if not evidence["methods"] and key not in manual:
            return
        conflicts = evidence.pop("conflicts")
        methods = evidence.pop("methods")
        row = {
            "left_source": left.source,
            "left_key": left.key,
            "right_source": right.source,
            "right_key": right.key,
            **evidence,
            "status": "pending_review" if conflicts else "accepted",
            "decision_method": "rule",
            "reason": ";".join(conflicts) if conflicts else "|".join(methods),
        }
        if key in manual:
            row.update(manual[key])
        rows[key] = row

    names = NameIndex(preferred, rules)
    geo = SpatialIndex(preferred)
    addresses = defaultdict(list)
    for record in records:
        if specific_address(record, rules):
            addresses[record.address_key].append(record)
    progress(f"Matching preferred sources: {len(preferred)} records")
    for record in preferred:
        for target, score in names.query(record, after=record.identity):
            consider(record, target, score)
        for target in geo.query(record, rules["coordinate_tolerance_m"]):
            consider(record, target)
    progress(f"Matching OSM to preferred sources; candidates={len(rows)}")
    for record in osm:
        for target, score in names.query(record):
            consider(record, target, score)
        for target in geo.query(record, rules["coordinate_tolerance_m"]):
            consider(record, target)
    osm_geo = SpatialIndex(osm)
    osm_names = NameIndex(osm, rules)
    progress(f"Matching neighboring OSM objects; candidates={len(rows)}")
    for record in osm:
        if record.name_keys and record.province_id:
            nearby = osm_geo.query(record, rules["osm_self_radius_m"])
            for target, score in osm_names.query(
                record, after=record.identity, targets=nearby
            ):
                consider(record, target, score)
        for target in osm_geo.query(record, rules["coordinate_tolerance_m"]):
            if target.identity > record.identity:
                consider(record, target)
    progress(f"Checking exact addresses and manual decisions; candidates={len(rows)}")
    for matches in addresses.values():
        for i, record in enumerate(matches):
            for target in matches[i + 1 :]:
                consider(record, target)
    for key in manual:
        if key[0] not in by_id or key[1] not in by_id:
            raise ValueError(f"Manual decision references absent sources: {key}")
        consider(by_id[key[0]], by_id[key[1]])
    return [rows[key] for key in sorted(rows)]


class Groups:
    def __init__(self, records, rules, rejected, manual_accepted):
        self.records = {r.identity: r for r in records}
        self.parent = {key: key for key in self.records}
        self.members = {key: {key} for key in self.records}
        self.rules, self.rejected, self.manual = rules, rejected, manual_accepted

    def root(self, key):
        while self.parent[key] != key:
            self.parent[key] = self.parent[self.parent[key]]
            key = self.parent[key]
        return key

    def merge(self, left, right):
        a, b = self.root(left), self.root(right)
        if a == b:
            return None
        if (
            len(self.members[a]) + len(self.members[b])
            > self.rules["maximum_group_size"]
        ):
            return "group_too_large"
        for x in sorted(self.members[a]):
            for y in sorted(self.members[b]):
                key = tuple(sorted((x, y)))
                if key in self.rejected:
                    return "rejected_pair_in_group"
                evidence = assess(self.records[x], self.records[y], self.rules)
                if evidence["conflicts"]:
                    return "cluster_" + evidence["conflicts"][0]
                if not evidence["methods"] and key not in self.manual:
                    return "cluster_no_direct_evidence"
        if len(self.members[a]) < len(self.members[b]):
            a, b = b, a
        self.parent[b] = a
        self.members[a].update(self.members.pop(b))
        return None


def stage(row):
    osm_count = (row["left_source"] == "osm") + (row["right_source"] == "osm")
    return {0: 0, 2: 1, 1: 2}[osm_count]


def rank(row):
    strong = "exact_address" in row["reason"] or "same_coordinates" in row["reason"]
    return (200 if strong else 0) + row["name_score"]


def evaluate(records, candidates, rules):
    rows = [dict(row) for row in candidates]
    rejected = {row_pair(r) for r in rows if r["status"] == "rejected"}
    manual = {
        row_pair(r)
        for r in rows
        if r["status"] == "accepted" and r["decision_method"] == "manual"
    }
    groups = Groups(records, rules, rejected, manual)
    for phase in range(3):
        eligible = [r for r in rows if stage(r) == phase and r["status"] == "accepted"]
        explicit = [r for r in eligible if r["decision_method"] == "manual"]
        automatic = [r for r in eligible if r["decision_method"] != "manual"]
        exact_strong = [
            r for r in automatic if r["name_score"] == 100 and rank(r) >= 200
        ]
        early = explicit + sorted(exact_strong, key=lambda r: row_pair(r))
        for row in early:
            failure = groups.merge(*row_pair(row))
            if failure:
                if row["decision_method"] == "manual":
                    raise ValueError(
                        f"Manual merge violates {failure}: {row_pair(row)}"
                    )
                row.update(status="pending_review", reason=failure)
        early_pairs = {row_pair(r) for r in exact_strong}
        remaining = [r for r in automatic if row_pair(r) not in early_pairs]
        partners = defaultdict(dict)
        initial_roots = {}
        for row in remaining:
            a, b = (groups.root(key) for key in row_pair(row))
            initial_roots[row_pair(row)] = a, b
            if a != b:
                partners[a][b] = max(partners[a].get(b, -1), rank(row))
                partners[b][a] = max(partners[b].get(a, -1), rank(row))
        choices, ambiguous = {}, set()
        for key, options in partners.items():
            ordered = sorted(options.items(), key=lambda item: (-item[1], item[0]))
            if (
                len(ordered) > 1
                and ordered[0][1] - ordered[1][1] < rules["ambiguity_margin"]
            ):
                ambiguous.add(key)
            choices[key] = ordered[0][0]
        for row in sorted(remaining, key=lambda r: (-rank(r), row_pair(r))):
            left, right = row_pair(row)
            a, b = initial_roots[row_pair(row)]
            separate = groups.root(left) != groups.root(right)
            if separate and (a in ambiguous or b in ambiguous):
                row.update(status="pending_review", reason="multiple_candidates")
                continue
            if separate and (choices.get(a, b) != b or choices.get(b, a) != a):
                row.update(status="pending_review", reason="weaker_candidate")
                continue
            failure = groups.merge(left, right)
            if failure:
                row.update(status="pending_review", reason=failure)
    return groups, rows
