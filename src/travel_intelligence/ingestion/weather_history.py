"""Missing point-days and native Open-Meteo evidence for the minimal history table."""

import csv
import hashlib
import json
import math
import time
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.error import URLError

from travel_intelligence.common.configuration import REPOSITORY_ROOT
from travel_intelligence.silver.weather_archive import map_record

from .bronze_read import BronzeObjectPin, BronzeSnapshotReader, pin_bronze_objects
from .bronze_selection import materializations_before, metadata_value
from .open_meteo_capture import capture, fetch_raw
from .open_meteo_request import DAILY, point_request_plan
from .weather_archive import adapt_archive

TABLE = "travel.silver_v2.weather_history"
BRONZE_KEY = ["bronze", "open_meteo", "history"]
SILVER_KEY = ["iceberg", "silver_v2", "weather_history"]
LEGACY_TABLE = "travel.silver_v2.weather_daily"
CONTRACT = "weather-history-v1"
KEY = ("province_id", "observation_date")
COORDINATES = REPOSITORY_ROOT / "ingestion/collectors/openmeteo/province_long_lat.csv"


def fingerprint(value):
    return (
        "sha256:"
        + hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()
    )


def scope_for(cutoff, start="", end="", provinces=()):
    last = cutoff.date() - timedelta(days=5)
    first = date.fromisoformat(start) if start else last.replace(day=1)
    last = date.fromisoformat(end) if end else last
    if first > last or last > cutoff.date() - timedelta(days=5):
        raise ValueError("Weather range must end at least five days before as_of")
    return {
        "start_date": first.isoformat(),
        "end_date": last.isoformat(),
        "province_ids": sorted(set(provinces)),
    }


def targets_from_catalog(catalog, selected=(), coordinates=COORDINATES):
    with Path(coordinates).open(encoding="utf-8-sig", newline="") as stream:
        points = list(csv.reader(stream, delimiter=";"))
    by_label = {}
    for label, lat, lon in points:
        lat, lon = float(lat), float(lon)
        if (
            label in by_label
            or not math.isfinite(lat + lon)
            or not -90 <= lat <= 90
            or not -180 <= lon <= 180
        ):
            raise ValueError("Duplicate label or invalid weather coordinate")
        by_label[label] = (lat, lon)
    targets = []
    for province in catalog["province"]:
        pid, name = province["province_id"], province["name"]
        names = (
            [name]
            if name in by_label
            else [
                d["name"]
                for d in catalog["destination"]
                if d["province_id"] == pid
                and d["destination_type"] == "city"
                and d["name"] in by_label
            ]
        )
        if len(names) != 1:
            raise ValueError(f"No unique existing source point for {pid}")
        label = names[0]
        destinations = [
            d["destination_id"]
            for d in catalog["destination"]
            if d["province_id"] == pid
            and d["name"] == label
            and d["destination_type"] in {"province", "city"}
        ]
        if len(destinations) != 1:
            raise ValueError(f"No unique source-point destination for {label}")
        targets.append(
            {
                "province_id": pid,
                "destination_id": destinations[0],
                "location_label_raw": label,
                "latitude": by_label[label][0],
                "longitude": by_label[label][1],
            }
        )
    unknown = set(selected) - {t["province_id"] for t in targets}
    if unknown:
        raise ValueError(f"Unknown province IDs: {sorted(unknown)}")
    if len(
        {(t["location_label_raw"], t["latitude"], t["longitude"]) for t in targets}
    ) != len(targets):
        raise ValueError("A weather source point maps to multiple provinces")
    return sorted(
        (t for t in targets if not selected or t["province_id"] in selected),
        key=lambda t: t["province_id"],
    )


def row_key(row):
    return row["province_id"], row["observation_date"]


def expected_keys(targets, scope):
    start, end = (date.fromisoformat(scope[k]) for k in ("start_date", "end_date"))
    return {
        (t["province_id"], start + timedelta(days=n))
        for t in targets
        for n in range((end - start).days + 1)
    }


def request_windows(days):
    """Group only contiguous missing dates; keep each native capture at most 31 days."""
    first = last = None
    for day in sorted(set(days)):
        if first is not None and (
            day != last + timedelta(days=1) or (day - first).days >= 31
        ):
            yield first, last
            first = None
        if first is None:
            first = day
        last = day
    if first is not None:
        yield first, last


def table_exists(database, name):
    return bool(
        database.fetch_all(
            "SELECT 1 FROM travel.information_schema.tables "
            "WHERE table_schema='silver_v2' AND table_name=?",
            [name],
        )
    )


def covered_keys(database, scope):
    if not table_exists(database, "weather_history"):
        return set()
    rows = database.fetch_all(
        f"SELECT province_id, observation_date FROM {TABLE} WHERE observation_date BETWEEN ? AND ?",
        [
            date.fromisoformat(scope["start_date"]),
            date.fromisoformat(scope["end_date"]),
        ],
    )
    return {row_key(r) for r in rows}


def legacy_inputs(database, store, scope, targets):
    """Bootstrap from native Bronze pins discovered via the existing Silver snapshot."""
    if not table_exists(database, "weather_daily"):
        return (), None
    refs = database.fetch_all(
        "SELECT snapshot_id FROM travel.silver_v2.\"weather_daily$refs\" WHERE name='main'"
    )
    if not refs:
        return (), None
    sid = refs[0]["snapshot_id"]
    labels = [t["location_label_raw"] for t in targets]
    rows = database.fetch_all(
        f"SELECT DISTINCT bronze_manifest_key FROM {LEGACY_TABLE} FOR VERSION AS OF ? "
        "WHERE source_date BETWEEN ? AND ? AND location_label_raw IN ("
        + ",".join("?" for _ in labels)
        + ")",
        [
            sid,
            date.fromisoformat(scope["start_date"]),
            date.fromisoformat(scope["end_date"]),
            *labels,
        ],
    )
    return pin_bronze_objects(store, [r["bronze_manifest_key"] for r in rows]), sid


def capture_index(cutoff, *, instance=None, current_run_id=None):
    records = list(
        materializations_before(
            BRONZE_KEY, cutoff, instance=instance, current_run_id=current_run_id
        )
    )
    pins, scope, first = {}, None, None
    for record in sorted(records, key=lambda r: (r.timestamp, r.storage_id)):
        meta = {
            k: metadata_value(v)
            for k, v in record.asset_materialization.metadata.items()
        }
        if meta.get("contract") != CONTRACT:
            continue
        if meta.get("scope"):
            scope = meta["scope"]
            start = scope.get("coverage_start_date", scope["start_date"])
            first = min(first or start, start)
        if meta.get("status") not in {"published", "already_published", "reused"}:
            continue
        pin = BronzeObjectPin(**meta["input_pin"])
        if not pin.manifest_key.startswith("bronze/_manifests/open_meteo/"):
            raise ValueError("Weather pin belongs to another source")
        if pin.manifest_key in pins and pins[pin.manifest_key] != pin:
            raise ValueError("Stored weather integrity pins disagree")
        pins[pin.manifest_key] = pin
    return tuple(pins.values()), {
        **scope,
        "coverage_start_date": first,
    } if scope else None


def read_history(store, pins, catalog, scope, cutoff, coordinates=COORDINATES):
    targets = targets_from_catalog(catalog, scope["province_ids"], coordinates)
    by_point = {
        (t["location_label_raw"], t["latitude"], t["longitude"]): t for t in targets
    }
    wanted = expected_keys(targets, scope)
    rows = {}
    for record in BronzeSnapshotReader(store, allowed_sources={"open_meteo"}).records(
        pins
    ):
        payload = json.loads(record["payload_json"])
        request = payload["request_context"]
        point = (
            payload["location_label_raw"],
            request["requested_latitude"],
            request["requested_longitude"],
        )
        target = by_point.get(point)
        if target is None:
            continue
        day = date.fromisoformat(payload["source_api_day"]["date"])
        key = target["province_id"], day
        if key not in wanted:
            continue
        ingested = record["ingested_at"]
        if isinstance(ingested, str):
            ingested = datetime.fromisoformat(ingested)
        if ingested > cutoff:
            raise ValueError("Weather Bronze is newer than the run cutoff")
        verified = map_record(record, CONTRACT)
        if datetime.fromisoformat(verified["source_collected_at_raw"]) > datetime.now(
            timezone.utc
        ):
            raise ValueError("Weather collection timestamp is in the future")
        rows.setdefault(
            key,
            {
                "province_id": target["province_id"],
                "destination_id": target["destination_id"],
                "observation_date": day,
                "latitude": verified["latitude"],
                "longitude": verified["longitude"],
                "temperature_min_c": verified["temperature_2m_min_source"],
                "temperature_mean_c": verified["temperature_2m_mean_source"],
                "temperature_max_c": verified["temperature_2m_max_source"],
                "rain_sum_mm": verified["rain_sum_source"],
            },
        )
    return list(rows.values())


class WeatherCaptureError(RuntimeError):
    def __init__(self, summary):
        self.summary = summary
        item = summary["items"][-1] if summary["items"] else {}
        self.status = item.get("http_status")
        super().__init__(
            f"Weather capture failed: HTTP {self.status}; {item.get('error', 'incomplete capture')}"
        )


def available_prefix(summary):
    """Recognize only a trailing NULL tail; preserve and re-request native evidence."""
    item = summary["items"][-1] if summary["items"] else {}
    if item.get("http_status") != 200 or not str(item.get("error", "")).startswith(
        "ValueError: Missing or nonfinite weather value:"
    ):
        return None
    raw = (Path(item["point_directory"]) / "response.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != item["response_sha256"]:
        raise ValueError("Unready response hash differs from receipt")
    daily = json.loads(raw)["daily"]
    missing = []
    for index, _ in enumerate(daily["time"]):
        values = [daily[field][index] for field in DAILY]
        if any(
            v is not None and (type(v) not in {int, float} or not math.isfinite(v))
            for v in values
        ):
            return None
        if any(v is None for v in values):
            missing.append(index)
        elif not values[0] <= values[1] <= values[2] or values[3] < 0:
            return None
    if not missing or missing != list(range(missing[0], len(daily["time"]))):
        return None
    return date.fromisoformat(daily["time"][missing[0]]) - timedelta(days=1)


def collect(
    target, first, last, cutoff, root, *, interval=15, timeout=60, fetcher=None
):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    plan = point_request_plan(target, first, last, COORDINATES)
    plan_path = root / (plan["plan_id"].split(":")[1] + ".json")
    raw = json.dumps(plan, ensure_ascii=True).encode()
    if not plan_path.exists():
        with plan_path.open("xb") as stream:
            stream.write(raw)
    elif plan_path.read_bytes() != raw:
        raise ValueError("Saved weather request specification differs")

    def bounded_fetch(url, limit):
        for attempt in range(3):
            try:
                result = (fetcher or fetch_raw)(url, limit)
                if result[0] < 500 or attempt == 2:
                    return result
            except (URLError, TimeoutError):
                if attempt == 2:
                    raise
            time.sleep(interval * 2**attempt)

    summary = capture(
        plan_path,
        plan["plan_id"],
        root,
        fetcher=bounded_fetch,
        timeout=timeout,
        min_interval=interval,
        max_rate_retries=0,
    )
    if not summary["complete"]:
        raise WeatherCaptureError(summary)
    batch = adapt_archive(summary["run_directory"])
    return replace(
        batch,
        rows=tuple(replace(r, ingested_at=cutoff.isoformat()) for r in batch.rows),
    ), summary
