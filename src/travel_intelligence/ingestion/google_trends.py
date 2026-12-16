"""Google Trends ingestion via pytrends with bounded rate-limit retries."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import tempfile
import time
from collections.abc import Iterable
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlencode

import yaml

from .adapters import BronzeAdapterResult, BronzeRow, canonical_json
from .bronze_writer import LocalObjectStore, MinioObjectStore, publish_bronze

BASE = "https://trends.google.com/trends"
CSV_OMITTED_QUERY_FIELDS = {"start", "end", "property", "client", "language"}
QUERY_FIELDS = CSV_OMITTED_QUERY_FIELDS | {
    "geo_id",
    "geo_name",
    "keyword",
    "search_geo",
    "category",
    "timezone_minutes",
}
CSV_POINT_FIELDS = ("collected_at", "timestamp", "date", "interest")
COMBINED_CSV_FIELDS = (*sorted(QUERY_FIELDS), *CSV_POINT_FIELDS)
NUMERIC_QUERY_FIELDS = {"category", "timezone_minutes"}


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


class GoogleTrendsAccessDenied(RuntimeError):
    """Stop collection when Google denies automated access."""


class PytrendsClient:
    def __init__(
        self, interval: float, max_retries: int, retry_delay: float,
        *, stop_on_denied: bool = False,
    ):
        self.interval = interval
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.last_request = 0.0
        self.client = None
        self.stop_on_denied = stop_on_denied

    def fetch(self, query: dict) -> dict:
        from pytrends import exceptions
        from pytrends.request import TrendReq
        from requests.exceptions import RequestException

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
                    if "isPartial" in frame.columns:
                        point["isPartial"] = bool(row["isPartial"])
                    timeline.append(point)
                return {"default": {"timelineData": timeline}}
            except (exceptions.ResponseError, RequestException) as exc:
                response = getattr(exc, "response", None)
                status = getattr(response, "status_code", None)
                body = getattr(response, "text", "").lower()
                denied = status in {403, 429} or any(
                    word in body for word in ("captcha", "unusual traffic", "/sorry/")
                )
                if self.stop_on_denied and denied:
                    raise GoogleTrendsAccessDenied(
                        f"Google Trends denied access (HTTP {status}); collection paused"
                    ) from exc
                if status is not None and status < 500 and status != 429:
                    raise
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
                time.sleep(self.retry_delay * 2**attempt)
        raise RuntimeError("Google Trends retry loop ended unexpectedly")


def prepare_snapshot(path: Path) -> BronzeAdapterResult:
    return prepare_batch(json.loads(path.read_text(encoding="utf-8")), path)


def prepare_batch(
    snapshot: dict, source_file: Path, *, ingested_at: str | None = None
) -> BronzeAdapterResult:
    query = snapshot["query"]
    if not isinstance(query, dict) or not QUERY_FIELDS <= query.keys():
        raise ValueError("Google Trends snapshot is missing query metadata")
    start, end = date.fromisoformat(query["start"]), date.fromisoformat(query["end"])
    if start > end:
        raise ValueError("Google Trends query start must be on or before end")
    collected_at = snapshot["collected_at"]
    if datetime.fromisoformat(collected_at).utcoffset() is None:
        raise ValueError("Google Trends collection timestamp must include a timezone")
    timeline = snapshot["response"]["default"]["timelineData"]
    if not isinstance(timeline, list) or not timeline:
        raise ValueError(
            f"No timeline data for {query['keyword']}; no zeros fabricated"
        )
    # Exclude collection clock from identity so identical responses are idempotent.
    raw = canonical_json({"query": query, "response": snapshot["response"]}).encode()
    digest = hashlib.sha256(raw).hexdigest()
    batch_id = f"google-trends-v1-{digest}"
    now = ingested_at or datetime.now(timezone.utc).isoformat()
    rows, seen = [], set()
    for index, point in enumerate(timeline):
        raw_time = point["time"]
        if type(raw_time) is not int and (
            not isinstance(raw_time, str)
            or not raw_time.isascii()
            or not raw_time.isdecimal()
        ):
            raise ValueError("Invalid Google Trends timeline timestamp")
        timestamp = int(raw_time)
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
        if not start <= period <= end:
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
                source_collected_at_raw=collected_at,
                source_file=str(source_file),
                payload_hash=hashlib.sha256(payload.encode()).hexdigest(),
                payload_json=payload,
            )
        )
    return BronzeAdapterResult(
        source_id="google_trends",
        record_type="interest_over_time",
        nested_field=None,
        source_file=str(source_file),
        rows=tuple(rows),
        batch_id=batch_id,
        input_sha256=digest,
        input_records=len(rows),
        accepted_records=len(rows),
        rejected_records=0,
        nested_review_count=0,
        warnings=(),
        errors=(),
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


def prepare_combined_csv(path: Path) -> tuple[BronzeAdapterResult, ...]:
    ingested_at = datetime.now(timezone.utc).isoformat()
    snapshots = {}
    with path.open(encoding="utf-8", newline="") as source:
        reader = csv.DictReader(source, strict=True)
        headers = reader.fieldnames or []
        if len(headers) != len(COMBINED_CSV_FIELDS) or set(headers) != set(
            COMBINED_CSV_FIELDS
        ):
            raise ValueError("Invalid Google Trends combined CSV header")
        for row in reader:
            if None in row or any(value is None for value in row.values()):
                raise ValueError("Invalid Google Trends combined CSV row width")
            if any(not row[field].strip() for field in QUERY_FIELDS - {"property"}):
                raise ValueError("Google Trends CSV is missing query metadata")
            query = {
                field: int(row[field]) if field in NUMERIC_QUERY_FIELDS else row[field]
                for field in QUERY_FIELDS
            }
            snapshot = snapshots.setdefault(
                canonical_json(query),
                {
                    "query": query,
                    "response": {"default": {"timelineData": []}},
                    "collected_at": row["collected_at"],
                },
            )
            if snapshot["collected_at"] != row["collected_at"]:
                raise ValueError("Conflicting collection timestamps for a Trends query")
            timestamp = row["timestamp"]
            if not timestamp.isascii() or not timestamp.isdecimal():
                raise ValueError("Invalid Google Trends timeline timestamp")
            period = datetime.fromtimestamp(int(timestamp), timezone.utc).date()
            if row["date"] != period.isoformat():
                raise ValueError("Google Trends CSV date does not match its timestamp")
            snapshot["response"]["default"]["timelineData"].append(
                {"time": timestamp, "value": [int(row["interest"])]}
            )
    if not snapshots:
        raise ValueError("Google Trends combined CSV has no timeline data")
    return tuple(
        prepare_batch(snapshot, path, ingested_at=ingested_at)
        for snapshot in snapshots.values()
    )


def csv_rows(snapshot: dict, query_fields: Iterable[str]):
    query = {field: snapshot["query"][field] for field in query_fields}
    for point in snapshot["response"]["default"]["timelineData"]:
        yield {
            **query,
            "collected_at": snapshot["collected_at"],
            "timestamp": point["time"],
            "date": datetime.fromtimestamp(int(point["time"]), timezone.utc)
            .date()
            .isoformat(),
            "interest": point["value"][0],
        }


def write_csv_snapshot(path: Path, snapshot: dict) -> None:
    query_fields = [
        field for field in snapshot["query"] if field not in CSV_OMITTED_QUERY_FIELDS
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=[*query_fields, *CSV_POINT_FIELDS])
        writer.writeheader()
        writer.writerows(csv_rows(snapshot, query_fields))


def write_combined_csv(path: Path, snapshots: list[dict], batch_ids: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as directory:
        temporary = Path(directory) / path.name
        with temporary.open("w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=COMBINED_CSV_FIELDS)
            writer.writeheader()
            for snapshot in snapshots:
                writer.writerows(csv_rows(snapshot, QUERY_FIELDS))
        # The export must round-trip without changing existing Bronze identities.
        if [batch.batch_id for batch in prepare_combined_csv(temporary)] != batch_ids:
            raise ValueError("Combined CSV cannot preserve the original Trends batches")
        temporary.chmod(0o644)
        temporary.replace(path)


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
        "--cache-only", action="store_true", help="Fail if a query is absent from cache"
    )
    destination = parser.add_mutually_exclusive_group()
    destination.add_argument(
        "--minio", action="store_true", help="Publish to existing MinIO bucket"
    )
    destination.add_argument(
        "--snapshot-dir", type=Path, help="Export JSON snapshots for Dagster import"
    )
    destination.add_argument(
        "--csv-output", type=Path, help="Export all selected queries in one CSV"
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
    snapshots, batch_ids = [], []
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
        if args.csv_output is not None and args.csv_output.resolve() == path.resolve():
            raise ValueError("Combined CSV output must differ from the per-query cache")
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
        elif args.cache_only:
            raise FileNotFoundError(f"Google Trends cache missing: {path}")
        else:
            response = client.fetch(query)
            snapshot = {
                "query": query,
                "response": response,
                "collected_at": datetime.now(timezone.utc).isoformat(),
            }
        # Validate before caching, so empty/error responses do not block retries.
        batch = prepare_batch(snapshot, path)
        if write_csv and not args.cache_only:
            write_csv_snapshot(path, snapshot)
        if args.csv_output is not None:
            snapshots.append(snapshot)
            batch_ids.append(batch.batch_id)
            continue
        if args.snapshot_dir is not None:
            target = args.snapshot_dir / f"{batch.batch_id}.json"
            target.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=target.parent) as directory:
                temporary = Path(directory) / target.name
                temporary.write_text(canonical_json(snapshot) + "\n", encoding="utf-8")
                temporary.chmod(0o644)
                temporary.replace(target)
            print(f"{province['geo_name']}: snapshot={target}", flush=True)
            continue
        result = publish_bronze(store, batch)
        print(
            f"{province['geo_name']}: {result.status}, rows={result.row_count}, "
            f"csv={path}, parquet={result.parquet_key}",
            flush=True,
        )
    if args.csv_output is not None:
        write_combined_csv(args.csv_output, snapshots, batch_ids)
        print(f"queries={len(batch_ids)}, snapshot={args.csv_output}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
