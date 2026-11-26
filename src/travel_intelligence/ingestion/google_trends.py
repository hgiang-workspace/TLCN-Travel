"""Google Trends ingestion via pytrends with bounded rate-limit retries."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import time
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlencode

import yaml

from .adapters import BronzeRow, canonical_json
from .bronze_writer import LocalObjectStore, MinioObjectStore, publish_bronze

BASE = "https://trends.google.com/trends"
CSV_OMITTED_QUERY_FIELDS = {"start", "end", "property", "client", "language"}


def load_provinces(path: Path) -> list[dict]:
    """Accept geographies, provinces, or a list of names/name+id mappings."""
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if isinstance(data, dict):
        data = data.get("geographies", data.get("provinces"))
    if not isinstance(data, list) or not data:
        raise ValueError("YAML must contain a nonempty geographies/provinces list")
    provinces, seen = [], set()
    for entry in data:
        if isinstance(entry, str):
            entry = {"name": entry}
        if not isinstance(entry, dict):
            raise ValueError("Province must be a name or mapping")
        name = entry.get("geo_name", entry.get("name"))
        identity = entry.get("geo_id", entry.get("id", name))
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Province name is required")
        if not isinstance(identity, str) or not identity or identity in seen:
            raise ValueError(f"Missing or duplicate province identity: {identity}")
        seen.add(identity)
        provinces.append({"geo_id": identity, "geo_name": name.strip()})
    return provinces


class PytrendsClient:
    def __init__(self, interval: float, max_retries: int, retry_delay: float):
        self.interval = interval
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.last_request = 0.0
        self.client = None

    def fetch(self, query: dict) -> dict:
        from pytrends import exceptions
        from pytrends.request import TrendReq

        for attempt in range(self.max_retries):
            time.sleep(max(0, self.interval - (time.monotonic() - self.last_request)))
            self.last_request = time.monotonic()
            try:
                if self.client is None:
                    self.client = TrendReq(hl="vi-VN", tz=420, timeout=(10, 60))
                self.client.build_payload(
                    [query["keyword"]],
                    timeframe=f"{query['start']} {query['end']}",
                    geo=query["search_geo"],
                    cat=query["category"],
                    gprop=query["property"],
                )
                frame = self.client.interest_over_time()
                if frame.empty:
                    raise ValueError(f"No timeline data for {query['keyword']}")
                timeline = []
                for timestamp, row in frame.iterrows():
                    point = {
                        "time": str(int(timestamp.timestamp())),
                        "value": [int(row[query["keyword"]])],
                    }
                    timeline.append(point)
                return {"default": {"timelineData": timeline}}
            except exceptions.TooManyRequestsError as exc:
                if attempt + 1 == self.max_retries:
                    raise RuntimeError(
                        f"Không thể lấy {query['keyword']} sau "
                        f"{self.max_retries} lần thử do giới hạn Google Trends."
                    ) from exc
                print(
                    f"Google Trends giới hạn truy cập; thử lại sau "
                    f"{self.retry_delay:g} giây "
                    f"(lần {attempt + 2}/{self.max_retries}).",
                    flush=True,
                )
                time.sleep(self.retry_delay)
        raise RuntimeError("Google Trends retry loop ended unexpectedly")


def prepare_batch(snapshot: dict, source_file: Path):
    query = snapshot["query"]
    timeline = snapshot["response"]["default"]["timelineData"]
    if not isinstance(timeline, list) or not timeline:
        raise ValueError(
            f"No timeline data for {query['keyword']}; no zeros fabricated"
        )
    # Exclude collection clock from identity so identical responses are idempotent.
    raw = canonical_json({"query": query, "response": snapshot["response"]}).encode()
    digest = hashlib.sha256(raw).hexdigest()
    batch_id = f"google-trends-v1-{digest}"
    now = datetime.now(timezone.utc).isoformat()
    rows, seen = [], set()
    for index, point in enumerate(timeline):
        timestamp = int(point["time"])
        period = datetime.fromtimestamp(timestamp, timezone.utc).date()
        values = point["value"]
        if (
            timestamp in seen
            or not isinstance(values, list)
            or len(values) != 1
            or type(values[0]) is not int
            or not 0 <= values[0] <= 100
        ):
            raise ValueError("Invalid/duplicate Google Trends timeline point")
        if (
            not date.fromisoformat(query["start"])
            <= period
            <= date.fromisoformat(query["end"])
        ):
            raise ValueError("Timeline point is outside requested window")
        seen.add(timestamp)
        payload = canonical_json(
            {
                **query,
                "timeline_point": point,
                "normalization_scope": "single_keyword_full_requested_window",
                "metric": "relative_search_interest_0_100",
            }
        )
        rows.append(
            BronzeRow(
                source_row_index=index,
                source_id="google_trends",
                record_type="interest_over_time",
                source_record_id=hashlib.sha256(
                    canonical_json({"query": query, "time": timestamp}).encode()
                ).hexdigest(),
                source_uri=f"{BASE}/explore?"
                + urlencode(
                    {
                        "q": query["keyword"],
                        "geo": query["search_geo"],
                        "date": f"{query['start']} {query['end']}",
                    }
                ),
                batch_id=batch_id,
                ingested_at=now,
                source_collected_at_raw=snapshot["collected_at"],
                source_file=str(source_file),
                payload_hash=hashlib.sha256(payload.encode()).hexdigest(),
                payload_json=payload,
            )
        )
    return SimpleNamespace(
        source_id="google_trends",
        record_type="interest_over_time",
        nested_field=None,
        rows=tuple(rows),
        batch_id=batch_id,
        input_sha256=digest,
        accepted_records=len(rows),
        rejected_records=0,
        nested_review_count=0,
    )


def read_csv_snapshot(path: Path, query: dict) -> dict:
    timeline = []
    collected_at = None
    with path.open(encoding="utf-8", newline="") as source:
        for row in csv.DictReader(source):
            if any(
                row[field] != str(value)
                for field, value in query.items()
                if field not in CSV_OMITTED_QUERY_FIELDS
            ):
                raise ValueError(f"Cached query mismatch: {path}")
            if not row["collected_at"] or collected_at not in (None, row["collected_at"]):
                raise ValueError(f"Invalid collection timestamp: {path}")
            collected_at = row["collected_at"]
            timeline.append({"time": row["timestamp"], "value": [int(row["interest"])]})
    return {
        "query": query,
        "response": {"default": {"timelineData": timeline}},
        "collected_at": collected_at,
    }


def write_csv_snapshot(path: Path, snapshot: dict) -> None:
    query = {
        field: value
        for field, value in snapshot["query"].items()
        if field not in CSV_OMITTED_QUERY_FIELDS
    }
    fields = [*query, "collected_at", "timestamp", "date", "interest"]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        for point in snapshot["response"]["default"]["timelineData"]:
            writer.writerow(
                {
                    **query,
                    "collected_at": snapshot["collected_at"],
                    "timestamp": point["time"],
                    "date": datetime.fromtimestamp(
                        int(point["time"]), timezone.utc
                    ).date().isoformat(),
                    "interest": point["value"][0],
                }
            )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--provinces",
        type=Path,
        default=Path("configs/geography/province_aliases.yaml"),
    )
    parser.add_argument("--start", type=date.fromisoformat, default=date(2020, 1, 1))
    parser.add_argument("--end", type=date.fromisoformat, default=date(2026, 12, 31))
    parser.add_argument("--keyword-template", default="du lịch {province}")
    parser.add_argument(
        "--search-geo", default="VN", help="Search origin, not destination"
    )
    parser.add_argument(
        "--province", action="append", help="Filter by exact name or ID"
    )
    parser.add_argument("--interval", type=float, default=15.0)
    parser.add_argument(
        "--max-retries",
        type=int,
        default=3,
        help="Maximum attempts, including the initial request",
    )
    parser.add_argument("--retry-delay", type=float, default=60.0)
    parser.add_argument("--output", type=Path, default=Path("data/google_trends"))
    parser.add_argument(
        "--minio", action="store_true", help="Publish to existing MinIO bucket"
    )
    args = parser.parse_args()
    end = min(args.end, date.today())
    if args.start > end or args.interval < 5:
        parser.error("start must be <= effective end; interval must be >= 5 seconds")
    if args.max_retries < 1 or args.retry_delay < 0:
        parser.error("max-retries must be >= 1; retry-delay must be >= 0")
    if "{province}" not in args.keyword_template:
        parser.error("keyword-template must include {province}")
    provinces = load_provinces(args.provinces)
    if args.province:
        known = {p[key] for p in provinces for key in ("geo_id", "geo_name")}
        unknown = set(args.province) - known
        if unknown:
            parser.error(f"Unknown provinces: {sorted(unknown)}")
        provinces = [
            p
            for p in provinces
            if p["geo_id"] in args.province or p["geo_name"] in args.province
        ]
    store = LocalObjectStore(args.output / "objects")
    if args.minio:
        from minio import Minio

        endpoint = os.environ.get("MINIO_ENDPOINT", "127.0.0.1:9000")
        secure = endpoint.startswith("https://")
        endpoint = endpoint.removeprefix("https://").removeprefix("http://").rstrip("/")
        store = MinioObjectStore(
            Minio(
                endpoint,
                access_key=os.environ["MINIO_ROOT_USER"],
                secret_key=os.environ["MINIO_ROOT_PASSWORD"],
                secure=secure,
            ),
            os.environ.get("S3_BUCKET", "travel-lakehouse"),
        )
    client = PytrendsClient(args.interval, args.max_retries, args.retry_delay)
    for province in provinces:
        query = {
            **province,
            "keyword": args.keyword_template.format(province=province["geo_name"]),
            "search_geo": args.search_geo,
            "start": str(args.start),
            "end": str(end),
            "category": 0,
            "property": "",
            "timezone_minutes": 420,
            "client": "pytrends",
            "language": "vi-VN",
        }
        key = hashlib.sha256(canonical_json(query).encode()).hexdigest()
        path = args.output / "raw" / f"{key}.csv"
        legacy_path = path.with_suffix(".json")
        write_csv = not path.exists()
        if not write_csv:
            snapshot = read_csv_snapshot(path, query)
        elif legacy_path.exists():
            snapshot = json.loads(legacy_path.read_text(encoding="utf-8"))
            if snapshot["query"] != query:
                raise ValueError(f"Cached query mismatch: {legacy_path}")
            for point in snapshot["response"]["default"]["timelineData"]:
                point.pop("isPartial", None)
        else:
            response = client.fetch(query)
            snapshot = {
                "query": query,
                "response": response,
                "collected_at": datetime.now(timezone.utc).isoformat(),
            }
        # Validate before caching, so empty/error responses do not block retries.
        batch = prepare_batch(snapshot, path)
        if write_csv:
            write_csv_snapshot(path, snapshot)
        result = publish_bronze(store, batch)
        print(
            f"{province['geo_name']}: {result.status}, rows={result.row_count}, "
            f"csv={path}, parquet={result.parquet_key}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
