"""Freeze eligible Iceberg attractions and distribute unfinished places to Kaggle."""

import argparse
import csv
import fcntl
import json
import shutil
import sys
import zipfile
from collections import defaultdict
from pathlib import Path
from uuid import uuid4

if __name__ == "__main__" and not __package__:
    sys.path[0] = str(Path(__file__).resolve().parents[2])

from travel_intelligence.common.configuration import load_yaml
from travel_intelligence.ingestion.osm_images import atomic, now, source_places
from travel_intelligence.ingestion.osm_maps_images import valid_image

FIELDS = [
    "place_id",
    "osm_type",
    "osm_id",
    "category",
    "place_name",
    "province_id",
    "province_name",
    "subcategory",
    "latitude",
    "longitude",
    "search_query",
]


def journal(path):
    if not path.exists():
        return []
    lines = path.read_bytes().splitlines(keepends=True)
    rows = []
    for i, line in enumerate(lines):
        try:
            if not line.endswith(b"\n"):
                raise ValueError("Incomplete final line")
            rows.append(json.loads(line))
        except (ValueError, UnicodeError):
            if i != len(lines) - 1:
                raise
            print(f"Ignoring incomplete journal tail in export snapshot {path}")
    return rows


def write_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=FIELDS, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(dict(row, category="attraction"))


def export(source, output, config):
    if (output / "manifest.json").exists():
        raise ValueError("Frozen export already exists. Choose a new output directory.")
    source = source.resolve()
    output = output.resolve()
    if output == source or source in output.parents:
        raise ValueError("Export must be separate from live crawler output")
    with (source / "crawler.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        pins, eligible, counts, rejected = source_places()
        states = {r["place_id"]: r for r in journal(source / "checkpoint.jsonl")}
        metadata = {r["image_id"]: r for r in journal(source / "metadata.jsonl")}
        for state in states.values():
            pending = state.get("pending_image")
            if pending:
                metadata.setdefault(pending["image_id"], pending)
        valid, invalid = defaultdict(list), []
        for record in metadata.values():
            path = (source / record["local_path"]).resolve()
            if source not in path.parents:
                raise ValueError("Source metadata path escapes crawler output")
            if valid_image(path, record, config):
                valid[record["place_id"]].append(record)
            else:
                invalid.append(record)
        done = {
            pid
            for pid, records in valid.items()
            if len({r["image_key"] for r in records}) >= config["images_per_place"]
        }
        remaining = sorted(
            [p for p in eligible if p["place_id"] not in done],
            key=lambda p: p["place_id"],
        )
        completed = sorted(
            [p for p in eligible if p["place_id"] in done], key=lambda p: p["place_id"]
        )
        output.mkdir(parents=True, exist_ok=True)
        write_csv(output / "attractions.csv", remaining)
        write_csv(output / "completed_places.csv", completed)
        atomic(output / "skipped_inputs.jsonl", rejected, jsonl=True)
        atomic(output / "invalid_seed_records.jsonl", invalid, jsonl=True)
        identifier = str(uuid4())
        manifest = {
            "export_id": identifier,
            "created_at": now(),
            "snapshots": pins,
            "source_counts": counts,
            "eligible_count": len(eligible),
            "excluded_completed": len(completed),
            "remaining_count": len(remaining),
            "sort": "place_id ascending lexical",
            "batch_size": 2000,
            "batch_count": 5,
            "valid_seed_images": sum(map(len, valid.values())),
            "invalid_seed_images": len(invalid),
            "batches": {},
        }
        allocations = {
            f"batch_{i}": remaining[i * 2000 : (i + 1) * 2000] for i in range(5)
        }
        allocations["fedora"] = remaining[10000:]
        profile = {
            k: config[k] for k in ("max_width", "jpeg_quality", "images_per_place")
        }
        for label, places in allocations.items():
            write_csv(output / "batches" / f"{label}.csv", places)
            seed = output / "seeds" / label / "attraction_images"
            seed.mkdir(parents=True, exist_ok=True)
            cp, records, failures = [], [], []
            for place in places:
                pid = place["place_id"]
                state = dict(states.get(pid, {}))
                for key in ("pending_image", "pause_reason", "last_error"):
                    state.pop(key, None)
                # Keep valid files and candidates, retry only missing image slots.
                state.update(
                    place_id=pid,
                    search_query=place["search_query"],
                    status="partial" if valid.get(pid) else "pending",
                    exhausted=False,
                    discovery_done=False,
                    profile=profile,
                )
                cp.append(state)
                for record in valid.get(pid, []):
                    target = seed / record["local_path"]
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(source / record["local_path"], target)
                    records.append(record)
            owned = {p["place_id"] for p in places}
            failures = [
                r
                for r in journal(source / "failed_places.jsonl")
                if r["place_id"] in owned
            ]
            atomic(seed / "checkpoint.jsonl", cp, jsonl=True)
            atomic(seed / "metadata.jsonl", records, jsonl=True)
            atomic(seed / "failed_places.jsonl", failures, jsonl=True)
            (seed / "crawling.log").touch()
            atomic(
                seed / "batch_info.json",
                {
                    "export_id": identifier,
                    "batch_id": label,
                    "place_ids": sorted(owned),
                    "seed_images": len(records),
                },
            )
            atomic(
                seed / "summary.json",
                {
                    "status": "prepared",
                    "eligible_places": len(places),
                    "images_saved": len(records),
                    "processed_places": 0,
                },
            )
            manifest["batches"][label] = {
                "count": len(places),
                "seed_images": len(records),
                "first_place_id": places[0]["place_id"] if places else None,
                "last_place_id": places[-1]["place_id"] if places else None,
            }
        atomic(output / "manifest.json", manifest)
        atomic(output / "image_config.json", dict(config, headless=True))
        archive = output.parent / "osm-attraction-images-input.zip"
        if archive.exists():
            archive = archive.with_name(f"osm-attraction-images-input-{identifier}.zip")
        with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as bundle:
            for path in sorted(output.rglob("*")):
                if path.is_file():
                    bundle.write(path, path.relative_to(output))
        print(json.dumps(manifest, ensure_ascii=False, indent=2))
        print("Kaggle input archive", archive)
        return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path("output/attraction_images"))
    parser.add_argument(
        "--output-dir", type=Path, default=Path("artifacts/osm-images-kaggle/input")
    )
    parser.add_argument("--config", default="configs/osm/images.yaml")
    args = parser.parse_args()
    export(args.source, args.output_dir, load_yaml(args.config))


if __name__ == "__main__":
    main()
