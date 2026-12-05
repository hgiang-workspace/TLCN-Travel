"""Source occurrence Facts sharing the recomputed M1/M2 release dimensions."""

from __future__ import annotations

import calendar
import csv
from collections import Counter
from datetime import date, timedelta
from io import StringIO

from travel_intelligence.gold.conformed_contracts import CALENDARS
from travel_intelligence.gold.conformed_events_contracts import (
    KEYS,
    REFERENCES,
    VERSION,
)
from travel_intelligence.gold.conformed_m1 import date_key, fingerprint, month_key, utc
from travel_intelligence.gold.conformed_services import (
    META,
    rows_fingerprint,
    unique,
    validate_services,
)
from travel_intelligence.gold.conformed_services_contracts import KEYS as M2_KEYS

MAPPING_PATH = "configs/geography/event_trends_mapping.csv"


def read_mapping(raw: bytes) -> dict[str, dict]:
    rows = list(csv.DictReader(StringIO(raw.decode("utf-8-sig"))))
    if not rows or any(
        set(r) != {"source_label", "geo_id", "mapping_basis"} for r in rows
    ):
        raise ValueError("Unexpected event mapping fields")
    unique(rows, ("source_label",), "event source labels")
    if any(not r["source_label"] or not r["mapping_basis"] for r in rows):
        raise ValueError("Missing event mapping label/basis")
    return {r["source_label"]: r for r in rows}


def build_events(base, events, *, build_inputs, mapping):
    release = fingerprint(build_inputs)
    validate_services(base, release)
    tables = {name: [dict(r) for r in base.get(name, [])] for name in KEYS}
    core = {k: tables["dim_source"][0][k] for k in META}
    meta = {**core, "contract_version": VERSION}
    if core["release_id"] != release:
        raise ValueError("Events and base Facts require the same NEW release")
    pin = build_inputs["silver_inputs"]["tourism_event"]
    mapping_hash = build_inputs["resource_sha256"][MAPPING_PATH]
    unique(events, ("event_sk",), "event source occurrences")

    def sk(kind, *parts):
        return fingerprint([kind, release, *parts])

    source = sk("source", "tourism_events")
    if any(r["source_id"] == "tourism_events" for r in tables["dim_source"]):
        raise ValueError("Events source already exists in base input")
    tables["dim_source"].append(
        {
            "source_sk": source,
            "source_id": "tourism_events",
            "source_name": "tourism_events",
            "source_type": "source_dataset",
            "is_eligible": True,
            "exclusion_reason": None,
            **meta,
        }
    )
    geography = {
        r["geo_id"]: r["geography_sk"]
        for r in tables["dim_geography"]
        if r["geo_level"] == "travel_area"
        and r["geography_basis"] == "product_travel_taxonomy"
    }
    dates = {r["date_sk"]: r for r in tables["dim_date"]}
    months = {r["month_sk"]: r for r in tables["dim_month"]}
    date_meta = {k: tables["dim_date"][0][k] for k in ("contract_version", "built_at")}

    def day(value):
        if type(value) is not date or not 2020 <= value.year <= 2100:
            raise ValueError("Unsupported source event date")
        key = date_key(value)
        dates[key] = {
            "date_sk": key,
            "calendar_date": value,
            "calendar_year": value.year,
            "calendar_quarter": (value.month - 1) // 3 + 1,
            "calendar_month": value.month,
            "month_start": value.replace(day=1),
            **date_meta,
        }
        return key

    registry, aliases = {}, {}
    for row in events:
        if row["silver_build_id"] != pin["build_id"]:
            raise ValueError("Mixed event Silver build")
        if row["mapping_sha256"] != mapping_hash:
            raise ValueError("Event mapping evidence differs from pinned resource")
        original_mapping = mapping.get(row["province_raw"])
        if original_mapping is None or (
            (original_mapping["geo_id"] or None) != row["geo_id"]
            or original_mapping["mapping_basis"] != row["mapping_basis"]
        ):
            raise ValueError(
                "Event mapping differs from original source-label decision"
            )
        if (
            not row["source_event_id"]
            or not row["event_name"]
            or not row["date_precision"]
        ):
            raise ValueError("Missing required event identity/name/date precision")
        if (
            type(row["start_date"]) is not date
            or type(row["end_date"]) is not date
            or row["end_date"] < row["start_date"]
        ):
            raise ValueError("Event end precedes source start")
        geo = geography.get(row["geo_id"])
        if row["mapping_status"] == "mapped" and geo is not None:
            status = "source_label_reporting_only"
        elif row["mapping_status"] == "unresolved" and row["geo_id"] is None:
            status = "unresolved"
        else:
            raise ValueError(
                "Event mapping cannot resolve to governed travel geography"
            )
        event = sk("event", "tourism_events", row["source_event_id"])
        dimension = {
            "event_sk": event,
            "source_sk": source,
            "source_event_id": row["source_event_id"],
            "event_name": row["event_name"],
            "event_type_raw": row["event_type_raw"],
            "description_raw": row["description"],
            "location_raw": row["location_raw"],
            "source_url": row["source_url"],
            **meta,
        }
        if event in registry and registry[event] != dimension:
            raise ValueError(
                "Conflicting descriptions for the same source event identity"
            )
        registry[event] = dimension
        collected = utc(row["collected_at_utc"])
        tables["fact_event_occurrence"].append(
            {
                "event_occurrence_sk": sk("event_occurrence", row["event_sk"]),
                "source_sk": source,
                "event_sk": event,
                "domain_sk": None,
                "source_occurrence_id": row["event_sk"],
                "venue_geography_sk": geo,
                "geography_mapping_status": status,
                "start_date_sk": day(row["start_date"]),
                "end_date_sk": day(row["end_date"]),
                "collected_date_sk": day((collected + timedelta(hours=7)).date()),
                "date_precision_status": row["date_precision"],
                "time_basis": (
                    "source_interval_precision_preserved_collection_not_event_time"
                ),
                "event_count": 1,
                "source_record_sk": row["source_record_sk"],
                **meta,
            }
        )
        alias_id = sk("event_venue_alias", row["province_raw"], mapping_hash)
        aliases[alias_id] = {
            "mapping_id": alias_id,
            "source_sk": source,
            "alias_namespace": "tourism_events_source_province",
            "source_label": row["province_raw"],
            "source_geography_version": mapping_hash,
            "role_code": "venue_reported",
            "geography_sk": geo,
            "mapping_status": status,
            "mapping_method": row["mapping_basis"],
            "mapping_version": VERSION,
            "evidence_uri": "repo:" + MAPPING_PATH,
            "evidence_hash": mapping_hash,
            **meta,
        }
    tables["dim_event"] = list(registry.values())
    tables["bridge_geography_alias"].extend(aliases.values())
    last = max(dates.values(), key=lambda r: r["date_sk"])["calendar_date"]
    last = last.replace(day=calendar.monthrange(last.year, last.month)[1])
    current = min(r["calendar_date"] for r in dates.values())
    while current <= last:
        day(current)
        months[month_key(current)] = {
            "month_sk": month_key(current),
            "month_start": current.replace(day=1),
            "calendar_year": current.year,
            "calendar_quarter": (current.month - 1) // 3 + 1,
            "calendar_month": current.month,
            "expected_days": calendar.monthrange(current.year, current.month)[1],
            **date_meta,
        }
        current += timedelta(days=1)
    tables["dim_date"], tables["dim_month"] = (
        list(dates.values()),
        list(months.values()),
    )
    for name in tables:
        tables[name].sort(key=lambda r: tuple(r[k] for k in KEYS[name]))
    validate_events(tables, release)
    return tables, {
        "events": {
            "source_rows": len(events),
            "event_identity_count": len(registry),
            "occurrence_rows": len(tables["fact_event_occurrence"]),
            "mapping_status_counts": dict(
                Counter(
                    r["geography_mapping_status"]
                    for r in tables["fact_event_occurrence"]
                )
            ),
            "date_precision_counts": dict(
                Counter(
                    r["date_precision_status"] for r in tables["fact_event_occurrence"]
                )
            ),
            "old_serving_mapped_only_rows": sum(
                r["mapping_status"] == "mapped" for r in events
            ),
            "unknown_geography_retained": True,
        },
        "table_counts": {k: len(v) for k, v in tables.items()},
        "table_content_fingerprints": {
            k: rows_fingerprint(v) for k, v in tables.items()
        },
    }


def validate_events(tables, release):
    if set(tables) != set(KEYS):
        raise ValueError("Incomplete Events candidate")
    validate_services({k: tables[k] for k in M2_KEYS}, release)
    for name, rows in tables.items():
        unique(rows, KEYS[name], name)
        if name not in CALENDARS and any(r["release_id"] != release for r in rows):
            raise ValueError("Mixed release membership")
    for child, local, parent, remote in REFERENCES:
        parents = {r[remote] for r in tables[parent]}
        if any(r[local] is not None and r[local] not in parents for r in tables[child]):
            raise ValueError(f"Orphan FK: {child}.{local}")
    events = {r["event_sk"]: r for r in tables["dim_event"]}
    unique(
        tables["dim_event"], ("source_sk", "source_event_id"), "source event identity"
    )
    unique(
        tables["fact_event_occurrence"],
        ("event_sk", "source_occurrence_id"),
        "event occurrence",
    )
    for row in tables["fact_event_occurrence"]:
        if (
            row["source_sk"] != events[row["event_sk"]]["source_sk"]
            or row["domain_sk"] is not None
            or row["event_count"] != 1
            or not row["date_precision_status"]
            or row["start_date_sk"] is None
            or row["end_date_sk"] is None
            or row["end_date_sk"] < row["start_date_sk"]
            or (row["venue_geography_sk"] is None)
            != (row["geography_mapping_status"] == "unresolved")
        ):
            raise ValueError("Inconsistent event source/grain/dates/mapping")
