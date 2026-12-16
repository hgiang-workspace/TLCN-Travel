"""Daily coverage, verified Bronze captures and source-only normalization."""

import hashlib
import json
from dataclasses import asdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from .bronze_read import BronzeObjectPin, BronzeSnapshotReader
from .bronze_selection import materializations_before, metadata_value
from .google_trends import PytrendsClient, prepare_batch
from .tripadvisor import canonical_json

TABLE = "travel.silver_v2.google_trends_daily"
BRONZE_KEY = ["bronze", "google_trends", "daily"]
SILVER_KEY = ["iceberg", "silver_v2", "google_trends_daily"]
CONTRACT = "google-trends-daily-v1"
KEY = ("province_id", "keyword", "search_geo", "observation_date")


def fingerprint(value):
    return "sha256:" + hashlib.sha256(canonical_json(value).encode()).hexdigest()


def scope_for(cutoff, start="", end="", provinces=()):
    last = cutoff.date() - timedelta(days=3)
    first = last.replace(day=1)
    start = date.fromisoformat(start) if start else first
    end = date.fromisoformat(end) if end else last
    if start > end or end > last:
        raise ValueError("Date range must end at least three days before as_of")
    return {
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "province_ids": sorted(set(provinces)),
    }


def targets_from_catalog(catalog, selected=()):
    targets = []
    for province in catalog["province"]:
        pid, name = province["province_id"], province["name"]
        matches = [
            d["destination_id"]
            for d in catalog["destination"]
            if d["province_id"] == pid
            and d["name"] == name
            and d["destination_type"] in {"province", "city"}
        ]
        if len(matches) != 1:
            raise ValueError(f"No unique province destination for {pid}")
        targets.append(
            {
                "province_id": pid,
                "destination_id": matches[0],
                "name": name,
                "keyword": f"du lịch {name}",
                "search_geo": "VN",
            }
        )
    unknown = set(selected) - {t["province_id"] for t in targets}
    if unknown:
        raise ValueError(f"Unknown province IDs: {sorted(unknown)}")
    return sorted(
        (t for t in targets if not selected or t["province_id"] in selected),
        key=lambda t: t["province_id"],
    )


def row_key(row):
    return tuple(row[k] for k in KEY)


def expected_keys(targets, scope):
    first, last = (date.fromisoformat(scope[k]) for k in ("start_date", "end_date"))
    return {
        (t["province_id"], t["keyword"], t["search_geo"], first + timedelta(days=n))
        for t in targets
        for n in range((last - first).days + 1)
    }


def request_windows(days):
    """Fetch only windows with missing dates; 90-day context keeps daily resolution."""
    days = sorted(set(days))
    while days:
        first = days[0]
        block = [d for d in days if d <= first + timedelta(days=89)]
        end = block[-1]
        yield end - timedelta(days=89), end
        days = days[len(block) :]


def covered_keys(database, scope):
    exists = database.fetch_all(
        "SELECT 1 FROM travel.information_schema.tables "
        "WHERE table_schema='silver_v2' AND table_name='google_trends_daily'"
    )
    if not exists:
        return set()
    rows = database.fetch_all(
        f"SELECT {', '.join(KEY)} FROM {TABLE} "
        "WHERE observation_date BETWEEN ? AND ? AND source_is_partial IS FALSE",
        (
            date.fromisoformat(scope["start_date"]),
            date.fromisoformat(scope["end_date"]),
        ),
    )
    return {row_key(r) for r in rows}


def capture_index(cutoff, *, instance=None, current_run_id=None):
    records = list(
        materializations_before(
            BRONZE_KEY,
            cutoff,
            instance=instance,
            current_run_id=current_run_id,
        )
    )
    captures, latest_scope, coverage_start = {}, None, None
    for record in sorted(records, key=lambda r: (r.timestamp, r.storage_id)):
        metadata = {
            k: metadata_value(v)
            for k, v in record.asset_materialization.metadata.items()
        }
        if metadata.get("contract") != CONTRACT:
            continue
        if metadata.get("scope"):
            latest_scope = metadata["scope"]
            start = latest_scope.get("coverage_start_date", latest_scope["start_date"])
            coverage_start = min(coverage_start or start, start)
        if metadata.get("status") not in {"published", "already_published"}:
            continue
        pin = BronzeObjectPin(**metadata["input_pin"])
        if not pin.manifest_key.startswith("bronze/_manifests/google_trends/"):
            raise ValueError("Daily capture points to a different Bronze source")
        if pin.manifest_key in captures and captures[pin.manifest_key] != pin:
            raise ValueError("Stored daily Bronze integrity pins disagree")
        captures[pin.manifest_key] = pin
    if latest_scope is not None:
        latest_scope = {**latest_scope, "coverage_start_date": coverage_start}
    return tuple(captures.values()), latest_scope


def read_daily(store, pins, catalog, scope, cutoff):
    """The first published final value wins, preserving append-only daily results."""
    targets = targets_from_catalog(catalog, scope["province_ids"])
    wanted = expected_keys(targets, scope)
    by_id = {t["province_id"]: t for t in targets}
    output, quality = {}, {"partial_points": 0, "unknown_partial_points": 0}
    reader = BronzeSnapshotReader(store, allowed_sources={"google_trends"})
    for pin in pins:
        records = list(reader.records((pin,)))
        days, groups = [], set()
        for record in records:
            payload = json.loads(record["payload_json"])
            if (
                hashlib.sha256(canonical_json(payload).encode()).hexdigest()
                != record["payload_hash"]
            ):
                raise ValueError("Daily payload hash differs from its Bronze envelope")
            if (
                record["record_type"] != "interest_over_time"
                or payload.get("daily_contract") != CONTRACT
            ):
                raise ValueError("Expected a daily Google Trends capture")
            collected = datetime.fromisoformat(record["source_collected_at_raw"])
            ingested = record["ingested_at"]
            if isinstance(ingested, str):
                ingested = datetime.fromisoformat(ingested)
            if (
                collected.utcoffset() is None
                or collected > datetime.now(timezone.utc)
                or ingested > cutoff
            ):
                raise ValueError("Daily capture is newer than the run cutoff")
            point = payload["timeline_point"]
            stamp = datetime.fromtimestamp(int(point["time"]), timezone.utc)
            day = stamp.date()
            if stamp.time().isoformat() != "00:00:00":
                raise ValueError("Daily response contains intraday timestamps")
            first, last = (date.fromisoformat(payload[k]) for k in ("start", "end"))
            if not first <= day <= last or day > cutoff.date() - timedelta(days=3):
                raise ValueError("Daily point is outside the finalized request window")
            days.append(day)
            query = {
                k: v
                for k, v in payload.items()
                if k not in {"timeline_point", "normalization_scope", "metric"}
            }
            groups.add(fingerprint(query))
            if (
                payload.get("search_geo") != "VN"
                or payload.get("category") != 0
                or payload.get("property") != ""
            ):
                raise ValueError("Daily capture has an incompatible search context")
            pid = payload["province_id"]
            target = by_id.get(pid)
            if target is None or payload["keyword"] != target["keyword"]:
                continue
            if payload["destination_id"] != target["destination_id"]:
                raise ValueError("Daily destination differs from the pinned geography")
            partial = point.get("isPartial")
            if partial is not None and type(partial) is not bool:
                raise ValueError("Invalid daily partial flag")
            if partial is not False:
                quality[
                    "partial_points" if partial is True else "unknown_partial_points"
                ] += 1
                continue
            values = point["value"]
            if (
                len(values) != 1
                or type(values[0]) is not int
                or not 0 <= values[0] <= 100
            ):
                raise ValueError("Invalid daily interest score")
            row = {
                "province_id": pid,
                "destination_id": target["destination_id"],
                "keyword": target["keyword"],
                "search_geo": "VN",
                "observation_date": day,
                "interest_score": values[0],
                "source_is_partial": False,
            }
            if row_key(row) in wanted:
                output.setdefault(row_key(row), row)
        ordered = sorted(days)
        if (
            len(groups) != 1
            or len(ordered) < 2
            or any(b - a != timedelta(days=1) for a, b in zip(ordered, ordered[1:]))
        ):
            raise ValueError(
                "Google response is not a consecutive daily series; no interpolation applied"
            )
    return list(output.values()), quality


def collect(target, first, last, cutoff, client=None):
    query = {
        "geo_id": target["province_id"],
        "geo_name": target["name"],
        "province_id": target["province_id"],
        "destination_id": target["destination_id"],
        "keyword": target["keyword"],
        "search_geo": "VN",
        "start": first.isoformat(),
        "end": last.isoformat(),
        "category": 0,
        "property": "",
        "timezone_minutes": 420,
        "client": "pytrends",
        "language": "vi-VN",
        "daily_contract": CONTRACT,
    }
    client = client or PytrendsClient(15, 3, 30, stop_on_denied=True)
    snapshot = {
        "query": query,
        "response": client.fetch(query),
        "collected_at": datetime.now(timezone.utc).isoformat(),
    }
    # Use the run cutoff for deterministic scope; collection has its own real clock.
    batch = prepare_batch(
        snapshot, Path("google_trends_daily"), ingested_at=cutoff.isoformat()
    )
    days = sorted(
        datetime.fromtimestamp(
            int(json.loads(r.payload_json)["timeline_point"]["time"]), timezone.utc
        )
        for r in batch.rows
    )
    if len(days) < 2 or any(b - a != timedelta(days=1) for a, b in zip(days, days[1:])):
        raise ValueError("Google did not return daily data; refusing to publish")
    if any(d.time().isoformat() != "00:00:00" for d in days):
        raise ValueError("Intraday response cannot be stored as daily data")
    return batch


def pins_metadata(pins):
    return [asdict(p) for p in pins]
