"""Rule-based province normalization for Silver place records."""

from __future__ import annotations

import hashlib
import re
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from travel_intelligence.common.configuration import (
    configuration_fingerprint,
    load_yaml,
)

PROVINCE_RULE_PATH = Path("configs/geography/province_aliases.yaml")
PLACE_CORRECTION_PATH = Path("configs/geography/place_corrections.yaml")


def _lookup_key(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value)
    ascii_like = "".join(char for char in decomposed if not unicodedata.combining(char))
    ascii_like = ascii_like.replace("đ", "d").replace("Đ", "D")
    return re.sub(r"[^a-z0-9]+", " ", ascii_like.lower()).strip()


def _geo_id(canonical_name: str) -> str:
    digest = hashlib.sha256(
        f"province-rules-v1|{_lookup_key(canonical_name)}".encode("utf-8")
    ).hexdigest()[:24]
    return f"vn-province:{digest}"


@dataclass(frozen=True)
class ProvinceRules:
    version: str
    fingerprint: str
    lookup: dict[str, str]
    geo_ids: dict[str, str]


@dataclass(frozen=True)
class TravelGeography:
    geo_id: str
    geo_name: str
    geo_kind: str


@dataclass(frozen=True)
class TravelGeographyTaxonomy:
    version: str
    fingerprint: str
    geographies: tuple[TravelGeography, ...]


@dataclass(frozen=True)
class PlaceCorrection:
    correction_id: str
    canonical_province: str
    rationale: str


def load_province_rules(path: str | Path = PROVINCE_RULE_PATH) -> ProvinceRules:
    value = load_yaml(path)
    version = value.get("version")
    canonical_names = value.get("canonical_names")
    aliases = value.get("aliases")
    if not isinstance(version, str) or not version:
        raise ValueError("province rules require a non-empty version")
    if (
        not isinstance(canonical_names, list)
        or not canonical_names
        or not all(isinstance(item, str) and item.strip() for item in canonical_names)
    ):
        raise ValueError("province rules require non-empty canonical_names")
    if not isinstance(aliases, dict):
        raise ValueError("province rules aliases must be a mapping")
    canonical = {item.strip() for item in canonical_names}
    if len(canonical) != len(canonical_names):
        raise ValueError("province rules contain duplicate canonical names")
    geo_ids = {name: _geo_id(name) for name in canonical}
    lookup: dict[str, str] = {}
    for name in canonical:
        lookup_key = _lookup_key(name)
        if lookup_key in lookup and lookup[lookup_key] != name:
            raise ValueError(f"province canonical collision: {name}")
        lookup[lookup_key] = name
    for raw_alias, target in aliases.items():
        if not isinstance(raw_alias, str) or not isinstance(target, str):
            raise ValueError("province aliases must map strings to strings")
        if target not in canonical:
            raise ValueError(f"province alias target is not canonical: {target}")
        alias_key = _lookup_key(raw_alias)
        previous = lookup.get(alias_key)
        if previous is not None and previous != target:
            raise ValueError(f"province alias collision: {raw_alias}")
        lookup[alias_key] = target
    return ProvinceRules(
        version=version,
        fingerprint=configuration_fingerprint(value),
        lookup=lookup,
        geo_ids=geo_ids,
    )


def load_travel_geography_taxonomy(
    path: str | Path = PROVINCE_RULE_PATH,
) -> TravelGeographyTaxonomy:
    """Load the product taxonomy without changing legacy Silver geo IDs."""
    value = load_yaml(path)
    rules = load_province_rules(path)
    version = value.get("travel_taxonomy_version")
    rows = value.get("geographies")
    allowed_kinds = {
        "province_like",
        "city_destination",
        "island_destination",
        "market_area",
    }
    if not isinstance(version, str) or not version:
        raise ValueError("travel geography taxonomy requires a version")
    if not isinstance(rows, list) or len(rows) != len(rules.geo_ids):
        raise ValueError("travel geography taxonomy must cover canonical names")
    geographies: list[TravelGeography] = []
    seen_ids: set[str] = set()
    seen_names: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("travel geography entries must be mappings")
        geo_id = row.get("geo_id")
        geo_name = row.get("geo_name")
        geo_kind = row.get("geo_kind")
        if not all(
            isinstance(item, str) and item.strip() for item in (geo_id, geo_name)
        ):
            raise ValueError("travel geography ID and name must be non-empty strings")
        if geo_kind not in allowed_kinds:
            raise ValueError("travel geography kind is not approved")
        if geo_id in seen_ids or geo_name in seen_names:
            raise ValueError("travel geography IDs and names must be unique")
        seen_ids.add(geo_id)
        seen_names.add(geo_name)
        geographies.append(TravelGeography(geo_id, geo_name, geo_kind))
    canonical_names = set(rules.geo_ids)
    if seen_names != canonical_names:
        raise ValueError("travel geographies must match canonical names exactly")
    return TravelGeographyTaxonomy(
        version=version,
        fingerprint=configuration_fingerprint(value),
        geographies=tuple(sorted(geographies, key=lambda item: item.geo_id)),
    )


PROVINCE_RULES = load_province_rules()


def load_place_corrections(
    path: str | Path = PLACE_CORRECTION_PATH,
    *,
    rules: ProvinceRules = PROVINCE_RULES,
) -> dict[str, PlaceCorrection]:
    value = load_yaml(path)
    corrections = value.get("corrections")
    if not isinstance(corrections, dict):
        raise ValueError("place corrections require a corrections mapping")
    result = {}
    for place_id, correction in corrections.items():
        if not isinstance(place_id, str) or not isinstance(correction, dict):
            raise ValueError("place correction entries must be mappings")
        correction_id = correction.get("correction_id")
        canonical = correction.get("canonical_province")
        rationale = correction.get("rationale")
        if not all(
            isinstance(item, str) and item.strip()
            for item in (correction_id, canonical, rationale)
        ):
            raise ValueError("place correction fields must be non-empty strings")
        if canonical not in rules.geo_ids:
            raise ValueError("place correction target is not a canonical province")
        result[place_id] = PlaceCorrection(correction_id, canonical, rationale)
    return result


PLACE_CORRECTIONS = load_place_corrections()


def normalize_province(
    value: Any, rules: ProvinceRules = PROVINCE_RULES
) -> dict[str, Any]:
    raw = value if isinstance(value, str) else None
    normalized = _lookup_key(raw) if raw and raw.strip() else None
    canonical = rules.lookup.get(normalized) if normalized else None
    if canonical is None:
        return {
            "province_raw": raw,
            "province_normalized": normalized,
            "province_geo_id": None,
            "province_canonical": None,
            "province_resolution_status": "unknown",
            "province_match_method": "unresolved",
            "province_rule_version": rules.version,
        }
    method = "exact" if raw and raw.strip() == canonical else "approved_alias"
    return {
        "province_raw": raw,
        "province_normalized": normalized,
        "province_geo_id": rules.geo_ids[canonical],
        "province_canonical": canonical,
        "province_resolution_status": "resolved",
        "province_match_method": method,
        "province_rule_version": rules.version,
    }


def normalize_place_province(
    place_id: str,
    value: Any,
    *,
    rules: ProvinceRules = PROVINCE_RULES,
    corrections: dict[str, PlaceCorrection] = PLACE_CORRECTIONS,
) -> dict[str, Any]:
    """Resolve an explicit place correction without overwriting raw provenance."""
    result = normalize_province(value, rules)
    correction = corrections.get(place_id)
    if correction is None:
        return {**result, "province_correction_id": None}
    canonical = correction.canonical_province
    return {
        **result,
        "province_normalized": _lookup_key(canonical),
        "province_geo_id": rules.geo_ids[canonical],
        "province_canonical": canonical,
        "province_resolution_status": "resolved",
        "province_match_method": "curated_place_correction",
        "province_rule_version": rules.version,
        "province_correction_id": correction.correction_id,
    }


__all__ = [
    "PROVINCE_RULE_PATH",
    "PLACE_CORRECTION_PATH",
    "PLACE_CORRECTIONS",
    "PlaceCorrection",
    "PROVINCE_RULES",
    "ProvinceRules",
    "TravelGeography",
    "TravelGeographyTaxonomy",
    "load_province_rules",
    "load_travel_geography_taxonomy",
    "normalize_province",
    "normalize_place_province",
]
