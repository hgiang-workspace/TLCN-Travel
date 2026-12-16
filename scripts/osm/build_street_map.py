"""Build the teammate's Tilemaker basemap and place centers from a local PBF."""

import sys
from pathlib import Path

# Keep the neighboring inspect.py CLI from shadowing Python's inspect module.
if __name__ == "__main__" and not __package__:
    sys.path[0] = str(Path(__file__).resolve().parents[2])

import argparse
import filecmp
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
IMAGE = (
    "ghcr.io/systemed/tilemaker@sha256:"
    "72e66108ed6e272c6373364d398fd28d5ff150fb8e88dac5882c2d97c91bfff3"
)


def fingerprint(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def validate_archive(path):
    with path.open("rb") as stream:
        if stream.read(8) != b"PMTiles\x03" or path.stat().st_size <= 127:
            raise ValueError(f"Not a PMTiles v3 archive: {path}")


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + "." + uuid4().hex + ".tmp")
    try:
        with temporary.open("w", encoding="utf-8") as stream:
            json.dump(value, stream, ensure_ascii=False, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def place_centers(pbf):
    import osmium

    class Centers(osmium.SimpleHandler):
        def __init__(self):
            super().__init__()
            self.rows = set()

        def node(self, node):
            kind = node.tags.get("place")
            if kind not in {"city", "town", "province", "state"}:
                return
            name = node.tags.get("name:vi") or node.tags.get("name")
            if name and node.location.valid():
                self.rows.add((name, node.location.lon, node.location.lat, kind))

    handler = Centers()
    handler.apply_file(
        str(pbf),
        locations=False,
        filters=[
            osmium.filter.EntityFilter(osmium.osm.NODE),
            osmium.filter.TagFilter(
                *[("place", kind) for kind in ("city", "town", "province", "state")]
            ),
        ],
    )
    if not handler.rows:
        raise ValueError("No named place centers found in the source PBF")
    return sorted(handler.rows)


def install(archive, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        validate_archive(target)
        if filecmp.cmp(archive, target, shallow=False):
            return "already_present"
        raise FileExistsError(
            f"Different installed basemap; preserve it before replacing: {target}"
        )
    temporary = target.with_name(target.name + "." + uuid4().hex + ".tmp")
    try:
        try:
            os.link(archive, temporary)
        except OSError:
            shutil.copy2(archive, temporary)
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)
    return "installed"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--pbf", type=Path, default=ROOT / "data/raw/vietnam-261213.osm.pbf"
    )
    parser.add_argument(
        "--archive", type=Path, default=ROOT / "data/processed/osm/vietnam.pmtiles"
    )
    parser.add_argument(
        "--target", type=Path, default=ROOT / "frontend/public/maps/vietnam.pmtiles"
    )
    parser.add_argument("--threads", type=int, default=3)
    parser.add_argument("--memory", default="3500m")
    args = parser.parse_args()
    if args.threads < 1:
        parser.error("--threads must be positive")
    pbf, archive, target = [p.resolve() for p in (args.pbf, args.archive, args.target)]
    if not pbf.is_file():
        parser.error(f"Missing local PBF: {pbf}")
    source_hash = fingerprint(pbf)
    receipt = archive.with_name(archive.name + ".json")
    identity = {"pbf_sha256": source_hash, "tilemaker_image": IMAGE, "logic_version": 1}
    centers_file = target.parent / "centers.json"
    if archive.exists():
        validate_archive(archive)
        if not receipt.is_file():
            raise ValueError(
                f"Cannot verify source of existing archive: missing {receipt}"
            )
        saved = json.loads(receipt.read_text())
        if any(saved.get(k) != v for k, v in identity.items()):
            raise ValueError(
                "Archive belongs to another input/version; "
                "use a separate --archive path"
            )
        centers = saved["centers"]
        status = "already_present"
    else:
        if target.exists():
            raise FileExistsError(f"Installed basemap already exists: {target}")
        archive.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix="street-map-", dir=archive.parent
        ) as folder:
            folder = Path(folder)
            (folder / "store").mkdir()
            name = "travel-osm-tiles-" + uuid4().hex[:12]
            command = [
                "docker",
                "run",
                "--rm",
                "--name",
                name,
                "--network",
                "none",
                "--memory",
                args.memory,
                "--cpus",
                str(args.threads),
            ]
            if hasattr(os, "getuid"):
                command.extend(["--user", f"{os.getuid()}:{os.getgid()}"])
            command.extend(
                [
                    "--mount",
                    f"type=bind,source={pbf},target=/input.osm.pbf,readonly",
                    "--mount",
                    f"type=bind,source={folder},target=/output",
                    "--entrypoint",
                    "/usr/src/app/tilemaker",
                    IMAGE,
                    "--input",
                    "/input.osm.pbf",
                    "--output",
                    "/output/build.pmtiles",
                    "--threads",
                    str(args.threads),
                    "--store",
                    "/output/store",
                    "--shard-stores",
                ]
            )
            print(f"Building {archive} from {pbf}", flush=True)
            try:
                subprocess.run(command, check=True)
            except BaseException:
                subprocess.run(["docker", "stop", "--time", "10", name], check=False)
                raise
            output = folder / "build.pmtiles"
            validate_archive(output)
            centers = place_centers(pbf)
            if fingerprint(pbf) != source_hash:
                raise ValueError("PBF changed during map build")
            output.replace(archive)
            write_json(receipt, {**identity, "centers": centers})
        status = "built"
    installed = install(archive, target)
    if not centers_file.is_file() or json.loads(centers_file.read_text()) != [
        list(c) for c in centers
    ]:
        write_json(centers_file, centers)
    print(
        json.dumps(
            {
                "status": status,
                "installed": installed,
                "archive": str(archive),
                "target": str(target),
                "bytes": archive.stat().st_size,
                "centers": len(centers),
                **identity,
            },
            ensure_ascii=False,
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
