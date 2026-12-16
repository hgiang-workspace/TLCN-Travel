"""Business-only dashboard facts; provenance lives in Iceberg snapshot summaries."""

import calendar
import hashlib
import json
import math
from collections import defaultdict

from travel_intelligence.gold.foody_map import project_record

SOURCES = {
    "trends": "google_trends_daily",
    "weather": "weather_history",
    "events": "tourism_events",
    "foody": "foody_places",
    "transport": "vexere_transport",
}
LEGACY = {
    "trends": "fact_search_interest_monthly",
    "weather": "fact_weather_monthly",
    "events": "fact_tourism_event",
    "foody": "fact_foody_map_place",
    "transport": "fact_transport_offer",
}
KEYS = {
    "trends": ("normalization_group", "period_start"),
    "weather": ("source_point_sk", "period_start"),
    "events": ("event_id",),
    "foody": ("place_id",),
    "transport": ("offer_sk",),
}


def fingerprint(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, default=str, separators=(",", ":")).encode()
    ).hexdigest()


def target(kind):
    return f"travel.gold_v2.{LEGACY[kind]}_current"


def unique(rows, keys):
    seen = set()
    for row in rows:
        key = tuple(row[k] for k in keys)
        if any(v is None for v in key) or key in seen:
            raise ValueError(f"Missing/duplicate business key: {keys}: {key}")
        seen.add(key)


def monthly_rows(kind, rows, provinces, *, as_of, contexts=None):
    """Exclude incomplete months and never mix Google normalization windows."""
    keys = ("province_id", "observation_date")
    if kind == "trends":
        keys = ("province_id", "keyword", "search_geo", "observation_date")
    unique(rows, keys)
    groups = defaultdict(list)
    excluded = defaultdict(int)
    for row in rows:
        if row["province_id"] not in provinces:
            raise ValueError("Unknown province in daily data")
        day = row["observation_date"]
        month = day.replace(day=1)
        if kind == "weather":
            values = [
                row[k]
                for k in (
                    "temperature_min_c",
                    "temperature_mean_c",
                    "temperature_max_c",
                    "rain_sum_mm",
                    "latitude",
                    "longitude",
                )
            ]
            if not all(math.isfinite(v) for v in values):
                raise ValueError("Invalid native weather measurement")
            if not values[0] <= values[1] <= values[2] or values[3] < 0:
                raise ValueError("Invalid native weather range")
            identity = (row["province_id"], row["latitude"], row["longitude"])
        else:
            if (
                row["source_is_partial"] is not False
                or not 0 <= row["interest_score"] <= 100
            ):
                raise ValueError("Unfinalized/invalid Google Trends value")
            context = (contexts or {}).get(tuple(row[k] for k in keys))
            if not context:
                excluded["missing_normalization_context_days"] += 1
                continue
            identity = (
                row["province_id"],
                row["keyword"],
                row["search_geo"],
                context["normalization_group"],
                context["request_start"],
                context["request_end"],
            )
        groups[(*identity, month)].append(row)
    result = []
    for identity, days in groups.items():
        month = identity[-1]
        expected = calendar.monthrange(month.year, month.month)[1]
        if (
            len(days) != expected
            or month >= as_of.date().replace(day=1)
            or {r["observation_date"].day for r in days} != set(range(1, expected + 1))
        ):
            excluded["incomplete_months"] += 1
            continue
        destinations = {r["destination_id"] for r in days}
        if len(destinations) != 1:
            raise ValueError("Destination changed within a monthly series")
        pid = identity[0]
        row = {
            "province_id": pid,
            "province_name": provinces[pid]["name"],
            "destination_id": days[0]["destination_id"],
            "period_start": month,
            "available_days": expected,
        }
        if kind == "weather":
            row.update(
                source_point_sk="sha256:"
                + fingerprint([pid, identity[1], identity[2]]),
                latitude=identity[1],
                longitude=identity[2],
                expected_days=expected,
                temperature_mean_c=math.fsum(r["temperature_mean_c"] for r in days)
                / expected,
                rain_sum_mm=math.fsum(r["rain_sum_mm"] for r in days),
            )
        else:
            row.update(
                keyword=identity[1],
                search_geo=identity[2],
                normalization_group=identity[3],
                request_start=identity[4],
                request_end=identity[5],
                interest_score=math.fsum(r["interest_score"] for r in days) / expected,
            )
        result.append(row)
    unique(result, KEYS[kind])
    return result, dict(excluded)


def build_rows(kind, rows, catalog, *, as_of, contexts=None, geometries=None):
    provinces = {
        r["province_id"]: r for r in catalog["province"] if r["valid_to"] is None
    }
    destinations = {
        r["destination_id"]: r["province_id"] for r in catalog["destination"]
    }
    regions = {r["region_id"]: r["name"] for r in catalog["region"]}
    for row in rows:
        for prefix in ("origin_", "destination_") if kind == "transport" else ("",):
            pid, did = row[prefix + "province_id"], row[prefix + "destination_id"]
            if pid is not None and pid not in provinces:
                raise ValueError(f"Unknown province: {pid}")
            if did is not None and (
                did not in destinations or destinations[did] != pid
            ):
                raise ValueError(f"Destination/province disagree: {did}/{pid}")
    if kind in {"weather", "trends"}:
        return monthly_rows(kind, rows, provinces, as_of=as_of, contexts=contexts)
    unique(rows, KEYS[kind])
    result = []
    for source in rows:
        if kind == "events":
            if source["end_date"] < source["start_date"]:
                raise ValueError("Event end precedes start")
            row = {
                **source,
                "province_name": provinces.get(source["province_id"], {}).get("name"),
            }
        elif kind == "foody":
            province = provinces[source["province_id"]]
            geo = {
                "province_id": source["province_id"],
                "province_name": province["name"],
                "region_id": province["region_id"],
                "region_name": regions[province["region_id"]],
            }
            # Reuse the verified Foody scale/range and boundary screening rules.
            projected = project_record(
                {
                    **source,
                    "observation_sk": source["place_id"],
                    "rating_source": source["rating"],
                    "rating_scale": 10,
                    "price_min_source": float(source["price_min"])
                    if source["price_min"] is not None
                    else None,
                    "price_max_source": float(source["price_max"])
                    if source["price_max"] is not None
                    else None,
                    "currency": "VND",
                    "review_count": source["source_review_count"],
                    "silver_build_id": "",
                    "bronze_manifest_key": "",
                    "source_payload_hash": "",
                },
                geo,
                geometries[source["province_id"]],
            )
            row = {
                **geo,
                **{
                    k: source[k]
                    for k in (
                        "place_id",
                        "destination_id",
                        "name",
                        "address",
                        "source_url",
                    )
                },
                "review_count": projected["review_count"],
                "rating": projected["rating_source"]
                if projected["rating_valid"]
                else None,
                "price_min": projected["price_min_source"]
                if projected["price_valid"]
                else None,
                "price_max": projected["price_max_source"]
                if projected["price_valid"]
                else None,
                **{
                    k: projected[k]
                    for k in ("latitude", "longitude", "location_status")
                },
            }
        else:
            if not (
                source["route_screening_status"] == "accepted"
                and not source["quality_codes"]
                and source["price_vnd"] is not None
                and source["price_vnd"] > 0
                and source["duration_min"] is not None
                and source["duration_min"] > 0
                and source["requested_origin"] == "Hồ Chí Minh"
                and source["requested_destination"]
                and source["requested_destination"].strip()
                and source["operator_name"]
                and source["operator_name"].strip()
                and source["departure_date"] is not None
                and source["transport_type"] in {"bus", "train", "flight"}
            ):
                continue
            row = dict(source)
        result.append(row)
    return result, {"excluded_rows": len(rows) - len(result)}


def api_projection(kind, inputs):
    """Alias business columns to the existing REST contract without fake metrics."""
    geo = "'vn-travel-geo:' || province_id"
    if kind == "trends":
        return (
            f"*, {geo} AS geo_id, province_name AS geo_name, false AS source_is_partial"
        )
    if kind == "weather":
        return (
            "*, province_name AS location_label_raw, "
            "source_point_sk || ':' || CAST(period_start AS VARCHAR) "
            "AS weather_month_sk, available_days AS valid_temperature_days, "
            "available_days AS valid_rain_days, "
            "true AS month_complete, '°C' AS temperature_unit, 'mm' AS rain_unit, "
            "'Asia/Ho_Chi_Minh' AS source_timezone"
        )
    if kind == "events":
        return (
            f"*, event_id AS event_sk, {geo} AS geo_id, event_type AS event_type_raw, "
            "province_name AS province_raw, location AS location_raw, "
            "CAST(date_trunc('month', start_date) AS DATE) AS start_month, "
            "CAST(date_trunc('month', end_date) AS DATE) AS end_month, "
            "'source_reported' AS date_precision"
        )
    if kind == "foody":
        boundary = inputs["boundary_sha256"]
        if len(boundary) != 64 or any(c not in "0123456789abcdef" for c in boundary):
            raise ValueError("Invalid verified Foody boundary digest")
        return (
            "place_id, destination_id, province_name, region_id, region_name, "
            "name, address, source_url, review_count, latitude, longitude, "
            "location_status, 'vn63:' || province_id AS province_id, "
            "place_id AS observation_sk, rating AS rating_source, "
            "rating IS NOT NULL AS rating_valid, price_min AS price_min_source, "
            "price_max AS price_max_source, "
            "(price_min IS NOT NULL AND price_max IS NOT NULL) AS price_valid, "
            f"'{boundary}' AS boundary_sha256"
        )
    methods = inputs["screening_methods"]
    if set(methods) != {"bus", "train", "flight"} or not all(
        isinstance(v, str) and v and len(v) <= 200 for v in methods.values()
    ):
        raise ValueError("Missing transport screening provenance")
    values = ",".join(
        "'" + methods[k].replace("'", "''") + "'" for k in ("bus", "train", "flight")
    )
    return (
        "*, element_at(map(ARRAY['bus','train','flight'], ARRAY["
        + values
        + "]), transport_type) AS route_screening_method"
    )
