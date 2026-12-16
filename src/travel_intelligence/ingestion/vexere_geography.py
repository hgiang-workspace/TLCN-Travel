"""Catalog geography for requested Vexere routes; source stops remain unverified."""

import csv
import hashlib
import json
import re
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

from travel_intelligence.common.configuration import REPOSITORY_ROOT, load_yaml
from travel_intelligence.silver.province import _lookup_key, load_province_rules

from .adapters import (
    ValidationIssue,
    _ingested_timestamp,
    adapt_vexere,
    batch_id_for,
    canonical_json,
    payload_hash,
)
from .json_snapshot import read_json_snapshot

VERSION = "vexere-route-geography-v1"
ROLE = "requested_route_not_verified_stops"
CONFIG = REPOSITORY_ROOT / "configs/geography/vexere_geography.yaml"
FIELDS = (
    "origin_province_id",
    "origin_destination_id",
    "destination_province_id",
    "destination_destination_id",
)


@dataclass
class VexereGeography:
    provinces: dict
    destinations: dict
    aliases: dict
    province_only: dict
    fingerprint: str
    config: Path

    def resolve(self, label, url, endpoint):
        key = _lookup_key(label) if isinstance(label, str) else ""
        by_name = [
            d for d in self.destinations.values() if _lookup_key(d["name"]) == key
        ]
        method, pid, did = "unresolved", None, None
        if len(by_name) == 1:
            pid, did = by_name[0]["province_id"], by_name[0]["destination_id"]
            method = "destination_name"
        elif key in self.province_only:
            pid, method = self.province_only[key], "configured_locality_province"
        elif key in self.aliases:
            canonical = _lookup_key(self.aliases[key])
            matches = [
                p
                for p in self.provinces.values()
                if _lookup_key(p["name"]) == canonical
            ]
            if len(matches) == 1:
                pid, method = matches[0]["province_id"], "province_alias"
        status = (
            "matched" if did is not None else ("province_only" if pid else "unresolved")
        )
        path = urlsplit(url or "").path
        if "-tu-" in path and "-di-" in path:
            origin, destination = path.split("-tu-", 1)[1].split("-di-", 1)
            segment = origin if endpoint == "origin" else destination
            url_provinces = set()
            by_province = {
                _lookup_key(p["name"]): p["province_id"]
                for p in self.provinces.values()
            }
            for alias, canonical in self.aliases.items():
                province = by_province.get(_lookup_key(canonical))
                if province and re.search(
                    r"(?:^|-)" + re.escape(alias.replace(" ", "-")) + r"(?:-|$)",
                    segment,
                ):
                    url_provinces.add(province)
            if pid and url_provinces and url_provinces != {pid}:
                return None, None, {"method": method, "status": "conflict"}
        return pid, did, {"method": method, "status": status}


def load_geography(config=CONFIG):
    config = Path(config).resolve()
    paths = (
        REPOSITORY_ROOT / "configs/geography/province.csv",
        REPOSITORY_ROOT / "configs/geography/destination.csv",
        REPOSITORY_ROOT / "configs/geography/province_aliases.yaml",
        config,
        Path(__file__),
        REPOSITORY_ROOT / "src/travel_intelligence/silver/province.py",
        REPOSITORY_ROOT / "src/travel_intelligence/ingestion/adapters.py",
    )
    raw = [p.read_bytes() for p in paths]
    rules = load_yaml(config)
    if rules["version"] != VERSION or rules["geography_version"] != "vn63-2024-12-31":
        raise ValueError("Unsupported Vexere geography rules")
    provinces = {}
    for row in csv.DictReader(raw[0].decode("utf-8-sig").splitlines()):
        if row["valid_to"].strip():
            continue
        pid = row["province_id"]
        if not pid or pid in provinces:
            raise ValueError("Duplicate/empty province ID")
        provinces[pid] = {"province_id": pid, "name": row["name"]}
    destinations = {}
    for row in csv.DictReader(raw[1].decode("utf-8-sig").splitlines()):
        did = int(row["destination_id"])
        if did <= 0 or did in destinations or row["province_id"] not in provinces:
            raise ValueError("Invalid destination catalog")
        destinations[did] = {**row, "destination_id": did}
    province_only = {_lookup_key(k): v for k, v in rules["province_only"].items()}
    if (
        not provinces
        or not destinations
        or any(p not in provinces for p in province_only.values())
    ):
        raise ValueError("Invalid Vexere province mapping")
    fingerprint = (
        "sha256:"
        + hashlib.sha256(VERSION.encode() + b"\0" + b"\0".join(raw)).hexdigest()
    )
    return VexereGeography(
        provinces,
        destinations,
        load_province_rules(paths[2]).lookup,
        province_only,
        fingerprint,
        config,
    )


def adapt_vexere_geography(
    path, *, ingested_at: datetime | None = None, geography=None
):
    geography = geography or load_geography()
    source, raw = read_json_snapshot(path)
    base = adapt_vexere(path)
    if base.rejected_records or not base.accepted_records:
        raise ValueError("Invalid/empty Vexere raw snapshot")
    if hashlib.sha256(raw).hexdigest() != base.input_sha256:
        raise ValueError("Vexere snapshot changed while reading")
    batch = batch_id_for(raw, "vexere", f"{VERSION}:{geography.fingerprint}")
    ingested = _ingested_timestamp(ingested_at)
    rows, warnings = [], list(base.warnings)
    for row, original in zip(base.rows, source, strict=True):
        if json.loads(row.payload_json) != original:
            raise ValueError("Vexere source row changed while reading")
        ids, methods = {}, {}
        for endpoint in ("origin", "destination"):
            pid, did, detail = geography.resolve(
                original.get(endpoint), original.get("source_url"), endpoint
            )
            ids.update(
                {f"{endpoint}_province_id": pid, f"{endpoint}_destination_id": did}
            )
            methods[endpoint] = detail
            if detail["status"] != "matched":
                warnings.append(
                    ValidationIssue(
                        f"{endpoint}_{detail['status']}",
                        str(original.get(endpoint)),
                        row.source_row_index,
                    )
                )
        for field, value in ids.items():
            if field in original and original[field] != value:
                raise ValueError(f"Conflicting existing Vexere {field}")
        metadata = {
            "version": VERSION,
            "fingerprint": geography.fingerprint,
            "raw_input_sha256": base.input_sha256,
            **methods,
        }
        for key, expected in (
            ("geography_role", ROLE),
            ("geography_mapping", metadata),
        ):
            if key in original and original[key] != expected:
                raise ValueError(f"Conflicting existing Vexere {key}")
        payload = {
            **original,
            **ids,
            "geography_role": ROLE,
            "geography_mapping": metadata,
        }
        rows.append(
            replace(
                row,
                batch_id=batch,
                ingested_at=ingested,
                payload_json=canonical_json(payload),
                payload_hash=payload_hash(payload),
            )
        )
    return replace(base, batch_id=batch, rows=tuple(rows), warnings=tuple(warnings))
