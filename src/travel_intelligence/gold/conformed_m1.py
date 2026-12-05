"""Pure builders for the Weather/Trends conformed candidate, without storage IO."""

from __future__ import annotations

import calendar
import hashlib
import json
import math
import unicodedata
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

from travel_intelligence.gold.conformed_contracts import (
    CALENDARS,
    CONTRACT_VERSION,
    KEYS,
    REFERENCES,
    TABLES,
)
from travel_intelligence.gold.weather_monthly import aggregate_months
from travel_intelligence.silver.province import load_travel_geography_taxonomy

VOLATILE = {"gold_run_id", "built_at"}


def json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_value(item) for item in value]
    return value


def fingerprint(value: Any) -> str:
    # stdlib JSON retains 64-bit IDs; snapshot IDs are still strings in reports.
    body = json.dumps(
        json_value(value),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest()


def utc(value: Any) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if value.utcoffset() is None:
            raise ValueError("Source timestamp string must include timezone")
    if not isinstance(value, datetime):
        raise ValueError("Expected a collected timestamp")
    # Spark TIMESTAMP returned with a UTC session is naive, representing UTC.
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def date_key(day: date) -> int:
    return day.year * 10000 + day.month * 100 + day.day


def month_key(day: date) -> int:
    return day.year * 100 + day.month


def load_policy(root: Path) -> tuple[dict, Any, dict]:
    path = root / "configs/gold/conformed_m1.json"
    config = json.loads(path.read_text(encoding="utf-8-sig"))
    if (
        config["contract_version"] != CONTRACT_VERSION
        or config["reporting_timezone"] != "Asia/Ho_Chi_Minh"
        or config["geography_taxonomy"] != "configs/geography/province_aliases.yaml"
        or config["publish_product_release"] is not False
        or config["unmapped_weather_policy"] != "preserve_null_geography"
        or config["weather_mapping_basis"]
        != "source_label_reporting_only_not_verified_point_containment"
    ):
        raise ValueError("Unsupported candidate M1 policy; review contract first")
    taxonomy_path = root / config["geography_taxonomy"]
    taxonomy = load_travel_geography_taxonomy(taxonomy_path)
    geography = {row.geo_id: row for row in taxonomy.geographies}
    labels = set()
    for row in config["weather_label_mappings"]:
        label = row["source_label"]
        if (
            label in labels
            or row["geo_id"] not in geography
            or geography[row["geo_id"]].geo_name != label
            or row["basis"] != "exact_governed_label_pilot"
        ):
            raise ValueError("Invalid/ambiguous pilot geography label mapping")
        labels.add(label)
    hashes = {
        "policy_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "taxonomy_sha256": hashlib.sha256(taxonomy_path.read_bytes()).hexdigest(),
    }
    return config, taxonomy, hashes


def build_candidate(
    weather_records: Iterable[dict],
    trends_records: Iterable[dict],
    *,
    config: dict,
    taxonomy: Any,
    build_inputs: dict,
    gold_run_id: str,
    built_at: datetime,
) -> tuple[dict[str, list[dict]], dict]:
    """Recompute from pinned Silver. No reads from old Gold and no fuzzy mapping."""
    release_id = fingerprint(build_inputs)
    lineage = {
        "release_id": release_id,
        "gold_run_id": gold_run_id,
        "contract_version": CONTRACT_VERSION,
        "config_fingerprint": fingerprint(
            {"config": config, "taxonomy": taxonomy.fingerprint}
        ),
        "source_release_id": fingerprint(build_inputs["silver_inputs"]),
        "built_at": utc(built_at),
    }
    result: dict[str, list[dict]] = {table.name: [] for table in TABLES}
    registry: dict[str, dict[Any, dict]] = {name: {} for name in result}

    def register(table: str, key: Any, row: dict) -> None:
        previous = registry[table].get(key)
        if previous is not None and previous != row:
            raise ValueError(f"Inconsistent dimension/member: {table}:{key}")
        registry[table][key] = row

    def sk(kind: str, *parts: Any) -> str:
        return fingerprint([kind, release_id, *parts])

    sources = {name: sk("source", name) for name in ("google_trends", "open_meteo")}
    for source_id, key in sources.items():
        register(
            "dim_source",
            key,
            {
                "source_sk": key,
                "source_id": source_id,
                "source_name": source_id,
                "source_type": "external_provider",
                "is_eligible": True,
                "exclusion_reason": None,
                **lineage,
            },
        )

    trend_records = list(trends_records)
    if not trend_records:
        raise ValueError("Empty Trends Silver build")
    seen = set()
    for row in trend_records:
        if (
            row["silver_build_id"]
            != build_inputs["silver_inputs"]["trends"]["build_id"]
        ):
            raise ValueError("Mixed Trends Silver builds")
        if row["observation_sk"] in seen:
            raise ValueError("Duplicate Trends observation")
        seen.add(row["observation_sk"])
        if type(row["period_open_at_collection"]) is not bool:
            raise ValueError("Unknown Trends open-period status")
        if (
            row["source_is_partial"] is not None
            and type(row["source_is_partial"]) is not bool
        ):
            raise ValueError("Invalid Trends partial flag")

    selected = [
        r
        for r in trend_records
        if not r["period_open_at_collection"] and r["source_is_partial"] is not True
    ]
    if not selected:
        raise ValueError("No closed eligible Trends months")
    dates = set()
    collection_dates = []
    # Supported M1 observations are 2020 onward, Vietnam UTC+07:00.
    # No optional tzdata dependency is needed for owner-run Windows unit tests.
    reporting_tz = timezone(timedelta(hours=7), config["reporting_timezone"])

    def collected(value: Any) -> tuple[datetime, int]:
        stamp = utc(value)
        if stamp.year < 2020:
            raise ValueError("M1 reporting-date policy supports 2020 onward only")
        local_day = stamp.replace(tzinfo=timezone.utc).astimezone(reporting_tz).date()
        dates.add(local_day)
        collection_dates.append(stamp)
        return stamp, date_key(local_day)

    daily_means: dict[tuple[str, date], list[tuple[date, float]]] = {}

    def weather_input():
        for row in weather_records:
            day = row["source_date"]
            if type(day) is not date:
                raise ValueError("Expected native weather source DATE")
            daily_means.setdefault(
                (row["source_point_sk"], day.replace(day=1)), []
            ).append((day, row["temperature_2m_mean_source"]))
            yield row

    weather_pin = build_inputs["silver_inputs"]["weather"]
    months, weather_summary = aggregate_months(
        weather_input(),
        release_id,
        weather_pin["build_id"],
        weather_pin["snapshot_id"],
    )
    if not months:
        raise ValueError("No complete eligible weather months")
    for row in months:
        collected(row["source_collected_at_raw"])
    for row in selected:
        collected(row["collected_at_utc"])
    effective_at = max(collection_dates)

    geographies = {g.geo_id: g for g in taxonomy.geographies}
    geo_keys = {
        geo_id: sk("geography", geo_id, taxonomy.version) for geo_id in geographies
    }
    for geo_id, geo in geographies.items():
        key = geo_keys[geo_id]
        register(
            "dim_geography",
            key,
            {
                "geography_sk": key,
                "geo_id": geo_id,
                "geo_name": geo.geo_name,
                "geo_level": "travel_area",
                "parent_geo_id": None,
                "coverage_tier": None,
                "resolution_status": "governed_travel_taxonomy",
                "valid_from": effective_at,
                "valid_to": None,
                "is_current": True,
                "geography_version": taxonomy.version,
                "geo_kind": geo.geo_kind,
                "parent_geography_sk": None,
                "geography_basis": "product_travel_taxonomy",
                **lineage,
            },
        )

    def alias(
        source_id: str,
        namespace: str,
        label: str,
        role: str,
        geo_key: str | None,
        status: str,
        method: str,
    ) -> None:
        key = sk("geo_alias", source_id, namespace, label, role, taxonomy.version)
        register(
            "bridge_geography_alias",
            key,
            {
                "mapping_id": key,
                "source_sk": sources[source_id],
                "alias_namespace": namespace,
                "source_label": label,
                "source_geography_version": taxonomy.version,
                "role_code": role,
                "geography_sk": geo_key,
                "mapping_status": status,
                "mapping_method": method,
                "mapping_version": CONTRACT_VERSION,
                "evidence_uri": "repo:configs/geography/province_aliases.yaml"
                if geo_key
                else None,
                "evidence_hash": taxonomy.fingerprint if geo_key else None,
                **lineage,
            },
        )

    def add_month(day: date) -> int:
        if type(day) is not date or day.day != 1:
            raise ValueError("Monthly grain requires first-of-month source DATE")
        key = month_key(day)
        register(
            "dim_month",
            key,
            {
                "month_sk": key,
                "month_start": day,
                "calendar_year": day.year,
                "calendar_quarter": (day.month - 1) // 3 + 1,
                "calendar_month": day.month,
                "expected_days": calendar.monthrange(day.year, day.month)[1],
                "contract_version": CONTRACT_VERSION,
                "built_at": utc(built_at),
            },
        )
        dates.add(day)
        return key

    series_months = set()
    series_contexts = {}
    for row in sorted(
        selected, key=lambda r: (r["normalization_group"], r["period_start"])
    ):
        period = row["period_start"]
        score = row["interest_score"]
        if type(score) is not int or not 0 <= score <= 100:
            raise ValueError("Invalid Trends interest score")
        if row["normalization_scope"] != "single_keyword_full_requested_window":
            raise ValueError("Unsupported Trends normalization scope")
        if not row["request_start"] <= period <= row["request_end"]:
            raise ValueError("Trends month outside request window")
        group = row["normalization_group"]
        series_context = (
            row["geo_id"],
            row["geo_name"],
            row["keyword"],
            row["request_start"],
            row["request_end"],
            row["search_geo"],
            row["search_property"],
            row["category"],
            row["timezone_minutes"],
            utc(row["collected_at_utc"]),
        )
        if group in series_contexts and series_contexts[group] != series_context:
            raise ValueError("Trends normalization group mixes source contexts")
        series_contexts[group] = series_context
        natural = (group, period)
        if natural in series_months:
            raise ValueError("Duplicate request/month")
        series_months.add(natural)
        text = unicodedata.normalize("NFC", row["keyword"])
        if not text.strip() or not group:
            raise ValueError("Missing Trends keyword/context")
        keyword_id = fingerprint(["literal_keyword", text, "NFC-v1"])
        keyword_sk = sk("keyword", keyword_id)
        register(
            "dim_keyword",
            keyword_sk,
            {
                "keyword_sk": keyword_sk,
                "keyword_id": keyword_id,
                "keyword_text": text,
                "keyword_kind": "literal_search_query",
                "language_code": None,
                "normalization_version": "NFC-v1",
                **lineage,
            },
        )
        request_sk = sk("trends_request", group)
        context = {
            "normalization_group": group,
            "keyword_sk": keyword_sk,
            "request_start": row["request_start"],
            "request_end": row["request_end"],
            "search_geo_raw": row["search_geo"],
            "search_property": row["search_property"],
            "category_code": row["category"],
            "timezone_minutes": row["timezone_minutes"],
            "normalization_scope": row["normalization_scope"],
        }
        register(
            "dim_trends_request",
            request_sk,
            {
                "request_sk": request_sk,
                **context,
                "search_area_geography_sk": None,
                "request_fingerprint": fingerprint(context),
                **lineage,
            },
        )
        geo = geographies.get(row["geo_id"])
        if geo and unicodedata.normalize("NFC", row["geo_name"]) != geo.geo_name:
            raise ValueError("Trends geo ID/name conflicts with pinned taxonomy")
        geography_sk = geo_keys.get(row["geo_id"])
        status = "governed_source_target" if geography_sk else "unresolved"
        alias(
            "google_trends",
            "source_geo_id",
            row["geo_id"],
            "search_target",
            geography_sk,
            status,
            "exact_taxonomy_id" if geography_sk else "none",
        )
        stamp, collected_key = collected(row["collected_at_utc"])
        result["fact_search_interest_monthly"].append(
            {
                "search_interest_sk": sk("search_interest", row["observation_sk"]),
                "source_sk": sources["google_trends"],
                "request_sk": request_sk,
                "keyword_sk": keyword_sk,
                "target_geography_sk": geography_sk,
                "geography_mapping_status": status,
                "month_sk": add_month(period),
                "collected_date_sk": collected_key,
                "collected_at_utc": stamp,
                "interest_score": score,
                "source_is_partial": row["source_is_partial"],
                "period_closed_at_collection": True,
                "source_observation_id": row["observation_sk"],
                "source_payload_hash": row["source_payload_hash"],
                **lineage,
            }
        )

    weather_mapping = {
        r["source_label"]: r["geo_id"] for r in config["weather_label_mappings"]
    }
    for row in months:
        point_sk = sk("weather_point", row["source_point_sk"])
        geography_sk = geo_keys.get(weather_mapping.get(row["location_label_raw"]))
        status = "source_label_reporting_only" if geography_sk else "unresolved"
        register(
            "dim_weather_point",
            point_sk,
            {
                "weather_point_sk": point_sk,
                "source_sk": sources["open_meteo"],
                "source_point_id": row["source_point_sk"],
                "location_label_raw": row["location_label_raw"],
                "requested_latitude": row["latitude"],
                "requested_longitude": row["longitude"],
                "returned_latitude": None,
                "returned_longitude": None,
                "source_timezone": row["source_timezone"],
                "geography_sk": geography_sk,
                "geography_mapping_status": status,
                "coordinate_basis": "requested_source_point",
                **lineage,
            },
        )
        alias(
            "open_meteo",
            "source_location_label",
            row["location_label_raw"],
            "point_reporting_target",
            geography_sk,
            status,
            "explicit_pilot_label_mapping" if geography_sk else "none",
        )
        _, collected_key = collected(row["source_collected_at_raw"])
        natural = (row["source_point_sk"], row["period_start"])
        total = math.fsum(v for _, v in sorted(daily_means[natural]))
        result["fact_weather_monthly"].append(
            {
                "weather_month_sk": sk("weather_month", row["weather_month_sk"]),
                "source_sk": sources["open_meteo"],
                "weather_point_sk": point_sk,
                "geography_sk": geography_sk,
                "geography_mapping_status": status,
                "month_sk": add_month(row["period_start"]),
                "collected_date_sk": collected_key,
                "weather_request_id": fingerprint(row["source_uri"]),
                "model_requested": "era5",
                "temperature_daily_mean_sum": total,
                "temperature_mean_c": row["temperature_mean_c"],
                "rain_sum_mm": row["rain_sum_mm"],
                **{
                    name: row[name]
                    for name in (
                        "expected_days",
                        "available_days",
                        "valid_temperature_days",
                        "valid_rain_days",
                        "month_complete",
                        "temperature_unit",
                        "rain_unit",
                        "source_uri",
                    )
                },
                **lineage,
            }
        )

    # Calendar is shared and reproducible; contains every day in covered full months.
    start = min(dates).replace(day=1)
    last = max(dates)
    end = last.replace(day=calendar.monthrange(last.year, last.month)[1])
    while start <= end:
        result["dim_date"].append(
            {
                "date_sk": date_key(start),
                "calendar_date": start,
                "calendar_year": start.year,
                "calendar_quarter": (start.month - 1) // 3 + 1,
                "calendar_month": start.month,
                "month_start": start.replace(day=1),
                "contract_version": CONTRACT_VERSION,
                "built_at": utc(built_at),
            }
        )
        add_month(start.replace(day=1))
        start += timedelta(days=1)
    for name, members in registry.items():
        if members:
            result[name] = [members[key] for key in sorted(members)]
    validate_candidate(result, release_id)
    summary = {
        "release_id": release_id,
        "weather": weather_summary,
        "trends_silver_rows": len(trend_records),
        "trends_gold_rows": len(selected),
        "trends_excluded_rows": len(trend_records) - len(selected),
        "table_counts": {name: len(rows) for name, rows in result.items()},
        "table_content_fingerprints": {
            name: content_fingerprint(rows) for name, rows in result.items()
        },
        "weather_geography_status_counts": dict(
            Counter(
                row["geography_mapping_status"] for row in result["dim_weather_point"]
            )
        ),
        "geography_semantics": (
            "travel taxonomy; weather mapping is source-label reporting only"
        ),
        "candidate_only": True,
        "product_release_published": False,
    }
    return result, summary


def content_fingerprint(rows: Iterable[dict]) -> str:
    values = [
        fingerprint({k: v for k, v in row.items() if k not in VOLATILE}) for row in rows
    ]
    return fingerprint(sorted(values))


def validate_candidate(tables: dict[str, list[dict]], release_id: str) -> None:
    if set(tables) != set(KEYS):
        raise ValueError("Unexpected candidate table set")
    for name, rows in tables.items():
        if not rows:
            raise ValueError(f"Empty candidate table: {name}")
        keys = [tuple(row[key] for key in KEYS[name]) for row in rows]
        if len(keys) != len(set(keys)):
            raise ValueError(f"Duplicate primary key: {name}")
        if name not in CALENDARS and any(
            row["release_id"] != release_id for row in rows
        ):
            raise ValueError(f"Mixed release membership: {name}")
    for child, local, parent, remote in REFERENCES:
        parent_keys = {
            (None if parent in CALENDARS else row["release_id"], row[remote])
            for row in tables[parent]
        }
        for row in tables[child]:
            if (
                row[local] is not None
                and (None if parent in CALENDARS else row["release_id"], row[local])
                not in parent_keys
            ):
                raise ValueError(f"Orphan foreign key: {child}.{local}")
    requests = {r["request_sk"]: r for r in tables["dim_trends_request"]}
    points = {r["weather_point_sk"]: r for r in tables["dim_weather_point"]}
    request_months = set()
    point_months = set()
    sources = {r["source_id"]: r["source_sk"] for r in tables["dim_source"]}
    for row in tables["fact_search_interest_monthly"]:
        key = (row["request_sk"], row["month_sk"])
        if key in request_months:
            raise ValueError("Duplicate Trends business grain")
        request_months.add(key)
        if (
            row["keyword_sk"] != requests[row["request_sk"]]["keyword_sk"]
            or row["source_sk"] != sources["google_trends"]
            or not 0 <= row["interest_score"] <= 100
        ):
            raise ValueError("Inconsistent Trends dimension/measure")
    for row in tables["fact_weather_monthly"]:
        point = points[row["weather_point_sk"]]
        key = (row["weather_point_sk"], row["weather_request_id"], row["month_sk"])
        if key in point_months:
            raise ValueError("Duplicate weather business grain")
        point_months.add(key)
        if (
            row["source_sk"] != point["source_sk"]
            or row["source_sk"] != sources["open_meteo"]
            or row["geography_sk"] != point["geography_sk"]
            or row["geography_mapping_status"] != point["geography_mapping_status"]
            or row["month_complete"] is not True
            or any(
                row[k] != row["expected_days"]
                for k in (
                    "available_days",
                    "valid_temperature_days",
                    "valid_rain_days",
                )
            )
            or round(
                row["temperature_daily_mean_sum"] / row["valid_temperature_days"], 6
            )
            != row["temperature_mean_c"]
        ):
            raise ValueError("Inconsistent weather dimension/measure")
