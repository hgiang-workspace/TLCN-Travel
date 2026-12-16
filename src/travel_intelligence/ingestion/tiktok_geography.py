"""Catalog IDs for TikTok search targets, without claiming video locations."""

import csv
import hashlib
import logging
from dataclasses import dataclass
from pathlib import Path

from travel_intelligence.common.configuration import REPOSITORY_ROOT
from travel_intelligence.silver.province import _lookup_key, load_province_rules

PROVINCES = REPOSITORY_ROOT / "configs/geography/province.csv"
DESTINATIONS = REPOSITORY_ROOT / "configs/geography/destination.csv"
ALIASES = REPOSITORY_ROOT / "configs/geography/province_aliases.yaml"
FIELDS = ("province_id", "destination_id")
ROLE = "search_target_not_verified_video_location"
VERSION = "tiktok-search-geography-v1"
LOGGER = logging.getLogger(__name__)


@dataclass
class TikTokGeography:
    provinces: dict
    destinations: dict
    aliases: dict
    fingerprint: str

    @property
    def metadata(self):
        return {
            "version": VERSION,
            "fingerprint": self.fingerprint,
            "province_role": ROLE,
        }

    def resolve(self, label):
        key = _lookup_key(label) if isinstance(label, str) else ""
        province = self.provinces.get(key) or self.provinces.get(
            _lookup_key(self.aliases.get(key, ""))
        )
        if province is None:
            LOGGER.warning("Unmapped TikTok search province: %r", label)
            return dict.fromkeys(FIELDS)
        destination = self.destinations.get(province)
        if destination is None:
            LOGGER.warning("No unique province-level destination for %s", province)
        return {"province_id": province, "destination_id": destination}

    def enrich(self, row):
        ids = self.resolve(row.get("province"))
        for name, expected in ids.items():
            actual = row.get(name)
            expected_type = str if name == "province_id" else int
            if actual is not None and (
                type(actual) is not expected_type or actual != expected
            ):
                raise ValueError(
                    f"Conflicting TikTok {name} for {row.get('province')!r}"
                )
        return {**row, **ids}

    def validate(self, row):
        if any(name not in row for name in FIELDS):
            raise ValueError(
                "TikTok geography requires both province_id and destination_id"
            )
        expected = self.enrich(row)
        if any(row[name] != expected[name] for name in FIELDS):
            raise ValueError("TikTok geography IDs differ from the search province")
        return {name: row[name] for name in FIELDS}


def load_geography(provinces=PROVINCES, destinations=DESTINATIONS, aliases=ALIASES):
    paths = tuple(Path(p).resolve() for p in (provinces, destinations, aliases))
    raw = [path.read_bytes() for path in paths]
    fingerprint = hashlib.sha256(VERSION.encode() + b"\0" + b"\0".join(raw)).hexdigest()
    province_rows = csv.DictReader(raw[0].decode("utf-8-sig").splitlines())
    province_lookup, names, seen = {}, {}, set()
    for row in province_rows:
        if row["valid_to"].strip():
            continue
        key, pid = _lookup_key(row["name"]), row["province_id"].strip()
        if not key or not pid or key in province_lookup or pid in seen:
            raise ValueError("Duplicate or empty active province in TikTok geography")
        province_lookup[key] = pid
        names[pid] = key
        seen.add(pid)
    if not province_lookup:
        raise ValueError("TikTok geography has no active provinces")
    destination_rows = csv.DictReader(raw[1].decode("utf-8-sig").splitlines())
    choices, ids = {}, set()
    for row in destination_rows:
        did, pid = int(row["destination_id"]), row["province_id"].strip()
        if did <= 0 or did in ids or pid not in seen:
            raise ValueError("Invalid destination/province catalog for TikTok")
        ids.add(did)
        if row["destination_type"] in {"province", "city"} and (
            _lookup_key(row["name"]) == names[pid]
        ):
            choices.setdefault(pid, []).append(did)
    rules = load_province_rules(paths[2])
    return TikTokGeography(
        province_lookup,
        {pid: values[0] for pid, values in choices.items() if len(values) == 1},
        rules.lookup,
        fingerprint,
    )


def enrich_checkpoint(batch, geography):
    run = batch["run"]
    prior = run.get("geography_mapping")
    if prior is not None and prior != geography.metadata:
        raise ValueError(
            "TikTok resume geography catalog changed; use the original catalogs"
        )
    keywords = [geography.enrich(row) for row in run["config"]["keywords"]]
    by_id = {row["keyword_id"]: row for row in keywords}
    associations = []
    for row in batch["associations"]:
        keyword = by_id.get(row["keyword_id"])
        if keyword is None or any(
            row.get(name) != keyword[name] for name in ("keyword", "province")
        ):
            raise ValueError("Saved TikTok association differs from its keyword")
        associations.append(geography.enrich(row))
    run["config"]["keywords"] = keywords
    run["geography_mapping"] = geography.metadata
    batch["associations"] = associations
    return batch


def bronze_geography(associations, metadata, geography=None):
    annotated = any(name in row for row in associations for name in FIELDS)
    if not annotated:
        if metadata.get("geography_mapping"):
            raise ValueError(
                "TikTok geography metadata exists but association IDs are missing"
            )
        return {}
    geography = geography or load_geography()
    if metadata.get("geography_mapping") != geography.metadata:
        raise ValueError("TikTok geography metadata does not match the catalogs")
    for row in associations:
        geography.validate(row)
    pairs = {tuple(row[name] for name in FIELDS) for row in associations}
    return (
        dict(zip(FIELDS, next(iter(pairs))))
        if len(pairs) == 1
        else dict.fromkeys(FIELDS)
    )
