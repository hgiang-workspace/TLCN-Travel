"""Merge Kaggle and Fedora outputs without changing or deleting source data."""

import argparse
import csv
import json
import os
import re
import shutil
import stat
import tempfile
import zipfile
from collections import Counter, defaultdict
from contextlib import ExitStack
from pathlib import Path, PurePosixPath
from urllib.parse import urlparse
from uuid import uuid4

from PIL import Image


def journal(path):
    if not path.exists():
        return []
    rows = []
    lines = path.read_bytes().splitlines(keepends=True)
    for index, line in enumerate(lines):
        try:
            if not line.endswith(b"\n"):
                raise ValueError("Incomplete journal line")
            rows.append(json.loads(line))
        except (ValueError, UnicodeError):
            if index != len(lines) - 1:
                raise ValueError(f"Corrupt non-final journal line in {path}") from None
    return rows


def append(path, row):
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(row, ensure_ascii=False) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def same_file(a, b):
    if a.stat().st_size != b.stat().st_size:
        return False
    with a.open("rb") as left, b.open("rb") as right:
        while True:
            chunk = left.read(65536)
            if chunk != right.read(65536):
                return False
            if not chunk:
                return True


def copy_file(source, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix(target.suffix + ".part")
    shutil.copy2(source, temporary)
    temporary.replace(target)


def safe_extract(archive, target):
    with zipfile.ZipFile(archive) as bundle:
        for member in bundle.infolist():
            name = PurePosixPath(member.filename)
            if (
                name.is_absolute()
                or ".." in name.parts
                or stat.S_ISLNK(member.external_attr >> 16)
            ):
                raise ValueError("Unsafe archive member")
            if (
                target / member.filename
            ).resolve() != target.resolve() and target.resolve() not in (
                target / member.filename
            ).resolve().parents:
                raise ValueError("Archive path escapes extraction directory")
        bundle.extractall(target)


def run(export_dir, inputs, output):
    export_dir, output = export_dir.resolve(), output.resolve()
    if output.exists() and any(output.iterdir()):
        raise ValueError(
            "Merge destination must be empty; source outputs remain unchanged"
        )
    canonical = {}
    for filename in ("attractions.csv", "completed_places.csv"):
        with (export_dir / filename).open(encoding="utf-8", newline="") as stream:
            for row in csv.DictReader(stream):
                if row["place_id"] in canonical:
                    raise ValueError("Duplicate place_id in fixed export")
                canonical[row["place_id"]] = row
    manifest = json.loads((export_dir / "manifest.json").read_text())
    output.mkdir(parents=True, exist_ok=True)
    for name in (
        "metadata.jsonl",
        "overflow_metadata.jsonl",
        "merge_events.jsonl",
        "invalid_records.jsonl",
        "failed_places.jsonl",
    ):
        (output / name).touch()
    selected, checkpoints, seen_ids = defaultdict(list), defaultdict(list), {}
    counts, sources = Counter(), []
    with ExitStack() as stack:
        roots = []
        for value in inputs:
            value = value.resolve()
            if value.is_file() and value.suffix == ".zip":
                temporary = Path(
                    stack.enter_context(
                        tempfile.TemporaryDirectory(prefix="merge-images-")
                    )
                )
                safe_extract(value, temporary)
                base = temporary
            else:
                base = value
            candidates = (
                [base]
                if (base / "metadata.jsonl").is_file()
                else sorted(p.parent for p in base.rglob("metadata.jsonl"))
            )
            if not candidates:
                raise ValueError(f"No image metadata found under {value}")
            roots.extend((value.name, p.resolve()) for p in candidates)
        for number, (label, root) in enumerate(roots):
            if root == output or root in output.parents or output in root.parents:
                raise ValueError("Merge destination must be separate from all sources")
            label = f"{number:02d}_{label}"
            info_path = root / "batch_info.json"
            owned = None
            if info_path.exists():
                info = json.loads(info_path.read_text())
                if info["export_id"] != manifest["export_id"]:
                    raise ValueError("A batch belongs to another frozen export")
                batch_id = info["batch_id"]
                with (export_dir / "batches" / f"{batch_id}.csv").open(
                    encoding="utf-8", newline=""
                ) as stream:
                    owned = {r["place_id"] for r in csv.DictReader(stream)}
                if set(info["place_ids"]) != owned:
                    raise ValueError("Batch ownership differs from fixed export")
            state = {r["place_id"]: r for r in journal(root / "checkpoint.jsonl")}
            for pid, value in state.items():
                if pid in canonical and (owned is None or pid in owned):
                    checkpoints[pid].append(value)
                else:
                    append(
                        output / "invalid_records.jsonl",
                        {
                            "source": label,
                            "reason": "checkpoint_place_outside_export",
                            "record": value,
                        },
                    )
                    counts["invalid_records"] += 1
            records = journal(root / "metadata.jsonl")
            pending = [
                s["pending_image"] for s in state.values() if s.get("pending_image")
            ]
            known = {r["image_id"] for r in records}
            records += [r for r in pending if r["image_id"] not in known]
            sources.append(
                {"label": label, "path": str(root), "metadata_records": len(records)}
            )
            tracked_paths = set()
            for original in records:
                counts["input_records"] += 1
                record = dict(original)
                pid, iid = record.get("place_id", ""), record.get("image_id", "")
                reason = None
                raw_path = Path(record.get("local_path", ""))
                # Older local-trial metadata may use a root-relative path.
                path = (root / raw_path).resolve()
                if raw_path.is_absolute() or root not in path.parents:
                    reason = "unsafe_local_path"
                elif (
                    not re.fullmatch(r"(?:node|way|relation)_[1-9]\d*", pid)
                    or pid not in canonical
                ):
                    reason = "unknown_or_invalid_place_id"
                elif owned is not None and pid not in owned:
                    reason = "place_outside_batch"
                elif not isinstance(iid, str) or not iid.startswith(pid + "_"):
                    reason = "image_id_does_not_belong_to_place"
                elif not path.is_file():
                    reason = "missing_image_file"
                else:
                    tracked_paths.add(path)
                    try:
                        with Image.open(path) as image:
                            width, height = image.size
                            if image.format != "JPEG" or width > 700:
                                raise ValueError("Expected JPEG width <= 700")
                            image.load()
                        if (
                            width != record.get("width")
                            or height != record.get("height")
                            or path.stat().st_size != record.get("bytes")
                        ):
                            raise ValueError("Image file and metadata disagree")
                    except (ValueError, OSError) as exc:
                        reason = "invalid_image: " + str(exc)
                if reason:
                    bad = {"source": label, "reason": reason, "record": original}
                    if (
                        path.is_file()
                        and root in path.parents
                        and reason != "unsafe_local_path"
                    ):
                        relative = (
                            Path("quarantine") / label / (uuid4().hex + path.suffix)
                        )
                        copy_file(path, output / relative)
                        bad["preserved_path"] = str(relative)
                    append(output / "invalid_records.jsonl", bad)
                    counts["invalid_records"] += 1
                    continue
                duplicate = next(
                    (
                        r
                        for r in selected[pid]
                        if same_file(path, output / r["local_path"])
                    ),
                    None,
                )
                if duplicate:
                    append(
                        output / "merge_events.jsonl",
                        {
                            "reason": "duplicate_image_bytes",
                            "kept_image_id": duplicate["image_id"],
                            "source": label,
                            "record": original,
                        },
                    )
                    counts["duplicate_records"] += 1
                    continue
                if iid in seen_ids:
                    append(
                        output / "merge_events.jsonl",
                        {
                            "reason": "image_id_collision",
                            "source": label,
                            "record": original,
                        },
                    )
                    counts["image_id_collisions"] += 1
                seen_ids[iid] = str(path)
                if len(selected[pid]) >= 3:
                    relative = Path("overflow_images") / pid / (uuid4().hex + ".jpg")
                    copy_file(path, output / relative)
                    record.update(
                        original_image_id=iid,
                        local_path=str(relative),
                        image_id=f"{pid}_overflow_{uuid4().hex}",
                        merge_source=label,
                    )
                    append(output / "overflow_metadata.jsonl", record)
                    counts["overflow_images"] += 1
                    continue
                slot = len(selected[pid]) + 1
                relative = Path("images") / pid / f"image_{slot:03d}.jpg"
                copy_file(path, output / relative)
                record.update(
                    image_id=f"{pid}_image_{slot:03d}",
                    slot=slot,
                    original_image_id=iid,
                    local_path=str(relative),
                    merge_source=label,
                )
                record.setdefault("google_place_name", None)
                record.setdefault("author", None)
                if not record.get("image_key"):
                    parsed = urlparse(record["image_url"])
                    record["image_key"] = parsed.hostname + re.sub(
                        r"=(w\d+|s\d+).*$", "", parsed.path
                    )
                selected[pid].append(record)
                append(output / "metadata.jsonl", record)
                counts["images_merged"] += 1
            for path in (root / "images").rglob("*.jpg"):
                if path.resolve() not in tracked_paths:
                    if path.is_symlink() or root not in path.resolve().parents:
                        append(
                            output / "invalid_records.jsonl",
                            {
                                "source": label,
                                "reason": "unsafe_untracked_image_path",
                                "path": str(path),
                            },
                        )
                        counts["invalid_records"] += 1
                        continue
                    relative = (
                        Path("untracked_images")
                        / label
                        / path.relative_to(root / "images")
                    )
                    copy_file(path, output / relative)
                    append(
                        output / "invalid_records.jsonl",
                        {
                            "source": label,
                            "reason": "file_without_metadata",
                            "preserved_path": str(relative),
                        },
                    )
                    counts["untracked_images"] += 1
            for failure in journal(root / "failed_places.jsonl"):
                append(
                    output / "failed_places.jsonl", dict(failure, merge_source=label)
                )
        with (output / "checkpoint.jsonl").open("w", encoding="utf-8") as stream:
            for pid, place in sorted(canonical.items()):
                records, prior = selected[pid], checkpoints[pid]
                statuses = {s["status"] for s in prior}
                if len(records) == 3:
                    status = "completed"
                elif records:
                    status = "partial"
                elif statuses and statuses <= {"no_images"}:
                    status = "no_images"
                elif statuses and statuses <= {"failed"}:
                    status = "failed"
                else:
                    status = "pending"
                candidates = {
                    c["image_key"]: c for s in prior for c in s.get("candidates", [])
                }
                value = {
                    "place_id": pid,
                    "search_query": place["place_name"] + " " + place["province_name"],
                    "status": status,
                    "exhausted": bool(prior)
                    and all(s.get("exhausted", False) for s in prior),
                    "profile": {
                        "max_width": 700,
                        "jpeg_quality": 75,
                        "images_per_place": 3,
                    },
                    "candidates": list(candidates.values()),
                    "discovery_done": False,
                }
                stream.write(json.dumps(value, ensure_ascii=False) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
    report = {
        "export_id": manifest["export_id"],
        "sources": sources,
        **counts,
        "places_with_images": len([p for p in selected if selected[p]]),
        "total_image_bytes": sum(
            r["bytes"] for records in selected.values() for r in records
        ),
        "source_data_modified": False,
        "overflow_policy": "Keep first three unique images per place. "
        "Preserve all extra images separately.",
    }
    (output / "merge_report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2)
    )
    (output / "summary.json").write_text(
        json.dumps({"status": "merged", **report}, ensure_ascii=False, indent=2)
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 2 if counts["invalid_records"] or counts["untracked_images"] else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--export-dir", type=Path, required=True)
    parser.add_argument("--input", type=Path, action="append", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    return run(args.export_dir, args.input, args.output_dir)


if __name__ == "__main__":
    raise SystemExit(main())
