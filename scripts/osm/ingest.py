"""Run national OSM ingestion stages using the existing Bronze v2 contract."""

import sys
from pathlib import Path

# Keep the inspection CLI from shadowing Python's standard-library inspect.
if __name__ == "__main__" and not __package__:
    sys.path[0] = str(Path(__file__).resolve().parents[2])

import argparse
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

from travel_intelligence.ingestion.osm import (
    DEFAULT_PBF,
    DEFAULT_RULES,
    atomic_json,
    check_download,
    extraction_identity,
    file_hash,
    filtered_snapshot,
    object_store,
    publish_osm,
    raw_snapshot,
    work_lock,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--stage",
        choices=["raw", "filter", "bronze", "all", "check-download"],
        default="all",
    )
    parser.add_argument("--pbf", type=Path, default=DEFAULT_PBF)
    parser.add_argument("--rules", type=Path, default=DEFAULT_RULES)
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=Path(os.getenv("OSM_WORK_DIR", "data/osm-work")),
    )
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--batch-size", type=int, default=10_000)
    parser.add_argument("--fail-after-shard", type=int)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    if args.stage == "check-download":
        print(json.dumps(check_download()))
        return
    as_of = args.as_of or datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
    if as_of.tzinfo is None:
        parser.error("--as-of must include a UTC offset")
    args.work_dir = args.work_dir.resolve()
    with work_lock(args.work_dir, "ingestion"), object_store() as store:
        if args.stage in {"raw", "all"}:
            raw = raw_snapshot(store, args.pbf, as_of)
        else:
            sha = file_hash(args.pbf)
            saved = store.get(f"bronze/osm/raw/sha256={sha}/snapshot.json")
            if saved is None:
                raise ValueError("Missing archived raw snapshot; run --stage raw first")
            raw = json.loads(saved)
        if any(
            datetime.fromisoformat(raw[field]) > as_of
            for field in ("snapshot_at", "collected_at")
        ):
            raise ValueError("OSM raw snapshot is later than the run cutoff")
        report = {
            "stage": args.stage,
            "snapshot_at": raw["snapshot_at"],
            "input_sha256": raw["input_sha256"],
            "raw_key": raw["raw_key"],
            "raw_counts": raw["fileinfo"]["data"]["count"],
            "status": raw.get("status"),
            "row_counts": {},
        }
        if args.stage in {"filter", "all"}:
            filtered = filtered_snapshot(args.pbf, raw, args.work_dir, args.rules)
            report.update(filtered)
            report["filtered_counts"] = filtered["filtered_fileinfo"]["data"]["count"]
        if args.stage == "bronze":
            receipt = (
                args.work_dir / extraction_identity(raw, args.rules) / "filtered.json"
            )
            if not receipt.is_file():
                raise ValueError("Missing filtered snapshot; run --stage filter first")
            filtered = json.loads(receipt.read_text())
            report["filtered_counts"] = filtered["filtered_fileinfo"]["data"]["count"]
        if args.stage in {"bronze", "all"}:
            bronze = publish_osm(
                store,
                raw,
                filtered,
                args.work_dir,
                args.rules,
                batch_size=args.batch_size,
                fail_after_shard=args.fail_after_shard,
            )
            report.update(
                {
                    k: bronze[k]
                    for k in (
                        "manifest_key",
                        "batch_id",
                        "extraction_counts",
                        "parquet_keys",
                    )
                }
            )
            report.update(
                status=bronze["publication_status"],
                row_counts={"osm_bronze": bronze["row_count"]},
            )
        if args.report:
            atomic_json(args.report, report)
        print(json.dumps(report, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
