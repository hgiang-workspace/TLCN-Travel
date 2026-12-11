"""Deterministic complete-calendar-month weather statistics from one Silver build."""

import calendar
import math
from collections.abc import Iterable
from datetime import date, datetime
from urllib.parse import parse_qsl, urlsplit

from travel_intelligence.ingestion.open_meteo_capture import FIXED_PARAMETERS
from travel_intelligence.ingestion.open_meteo_request import ENDPOINT
from travel_intelligence.silver.weather import digest

POINT_FIELDS = (
    "location_label_raw", "latitude", "longitude", "source_timezone",
    "temperature_unit", "rain_unit", "source_uri", "source_collected_at_raw",
    "bronze_manifest_key",
)


def finite(value) -> bool:
    return (
        not isinstance(value, bool) and isinstance(value, (int, float))
        and math.isfinite(value)
    )


def next_month(value: date) -> date:
    return date(value.year + value.month // 12, value.month % 12 + 1, 1)


def aggregate_months(
    records: Iterable[dict], gold_build_id: str, silver_build_id: str,
    silver_snapshot_id: str,
) -> tuple[list[dict], dict]:
    """Do not fill missing dates, mix builds, or turn partial sums into full months."""
    points, buckets = {}, {}
    observation_keys, daily_keys = set(), set()
    source_count = 0
    for row in records:
        if row["silver_build_id"] != silver_build_id:
            raise ValueError("Monthly weather input mixes Silver builds")
        if (
            row.get("units_verified", True) is not True
            or row.get("date_timezone_verified", True) is not True
            or row["temperature_unit"] != "°C" or row["rain_unit"] != "mm"
            or row["source_timezone"] not in {"Asia/Ho_Chi_Minh", "Asia/Saigon"}
            or row.get("quality_codes", []) != []
        ):
            raise ValueError("Monthly weather requires verified native API metadata")
        point = row["source_point_sk"]
        day = row["source_date"]
        if type(day) is not date or row.get("source_date_raw", day.isoformat()) != day.isoformat():
            raise ValueError("Weather month input requires source calendar DATE")
        observation = row["observation_sk"]
        if not isinstance(observation, str) or not observation:
            raise ValueError("Missing weather observation key")
        if observation in observation_keys or (point, day) in daily_keys:
            raise ValueError("Duplicate weather observation or source-point day")
        observation_keys.add(observation)
        daily_keys.add((point, day))
        source_count += 1
        metadata = {field: row[field] for field in POINT_FIELDS}
        if point in points:
            if metadata != points[point]["metadata"]:
                raise ValueError("Weather point metadata changes within a Silver build")
        else:
            label, lat, lon = (
                metadata["location_label_raw"],
                metadata["latitude"], metadata["longitude"],
            )
            if (
                not isinstance(label, str) or not label.strip()
                or not finite(lat) or not finite(lon)
                or not -90 <= lat <= 90 or not -180 <= lon <= 180
                or point != digest(["weather_source_point", label.strip(), lat, lon])
            ):
                raise ValueError("Invalid requested weather source point identity")
            uri = urlsplit(metadata["source_uri"] or "")
            pairs = parse_qsl(uri.query, keep_blank_values=True)
            params = dict(pairs)
            if (
                f"{uri.scheme}://{uri.netloc}{uri.path}" != ENDPOINT or uri.fragment
                or len(pairs) != len(params)
                or set(params) != set(FIXED_PARAMETERS) | {
                    "latitude", "longitude", "start_date", "end_date",
                }
                or any(params.get(k) != v for k, v in FIXED_PARAMETERS.items())
                or float(params["latitude"]) != lat or float(params["longitude"]) != lon
                or not metadata["source_collected_at_raw"]
                or not metadata["bronze_manifest_key"]
            ):
                raise ValueError("Unverified native weather request/lineage context")
            collected = datetime.fromisoformat(metadata["source_collected_at_raw"])
            if collected.utcoffset() is None:
                raise ValueError("Weather collection time must retain its timezone")
            start = date.fromisoformat(params["start_date"])
            end = date.fromisoformat(params["end_date"])
            if start > end:
                raise ValueError("Invalid native weather request date range")
            points[point] = {"metadata": metadata, "start": start, "end": end}
            month = start.replace(day=1)
            while month <= end:
                buckets[(point, month)] = []
                month = next_month(month)
        if not points[point]["start"] <= day <= points[point]["end"]:
            raise ValueError("Weather day is outside the recorded request period")
        buckets[(point, day.replace(day=1))].append(row)
    if not source_count:
        raise ValueError("Monthly weather source build is empty")

    output, excluded = [], []
    for (point, month), records_in_month in sorted(buckets.items()):
        daily = sorted(records_in_month, key=lambda row: row["source_date"])
        expected = calendar.monthrange(month.year, month.month)[1]
        temperatures, rain = [], []
        for row in daily:
            low, mean, high = (
                row["temperature_2m_min_source"], row["temperature_2m_mean_source"],
                row["temperature_2m_max_source"],
            )
            if all(finite(v) for v in (low, mean, high)) and low <= mean <= high:
                temperatures.append(mean)
            if finite(row["rain_sum_source"]) and row["rain_sum_source"] >= 0:
                rain.append(row["rain_sum_source"])
        metadata = points[point]["metadata"]
        coverage = {
            "expected_days": expected, "available_days": len(daily),
            "valid_temperature_days": len(temperatures), "valid_rain_days": len(rain),
        }
        if any(value != expected for value in coverage.values()):
            excluded.append({
                "source_point_sk": point,
                "location_label_raw": metadata["location_label_raw"],
                "period_start": month.isoformat(), **coverage,
            })
            continue
        output.append({
            "weather_month_sk": digest(["weather_month_v1", point, month.isoformat()]),
            "gold_build_id": gold_build_id, "source_point_sk": point, **metadata,
            "period_start": month,
            # Stable date order + fsum + documented precision make reruns comparable.
            "temperature_mean_c": round(math.fsum(temperatures) / expected, 6),
            "rain_sum_mm": round(math.fsum(rain), 6), **coverage,
            "month_complete": True, "silver_build_id": silver_build_id,
            "silver_snapshot_id": str(silver_snapshot_id),
        })
    represented = sum(row["available_days"] for row in output)
    return output, {
        "silver_rows": source_count, "source_point_count": len(points),
        "candidate_months": len(buckets), "gold_rows": len(output),
        "excluded_month_count": len(excluded),
        "represented_daily_rows": represented,
        "excluded_daily_rows": source_count - represented,
        "excluded_months": excluded,
    }
