"""Content-pinned national OSM snapshots, filtering and Bronze publication."""

from __future__ import annotations

import fcntl
import hashlib
import importlib.metadata
import json
import os
import re
import subprocess
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen

import yaml
from minio import Minio

from travel_intelligence.ingestion.bronze_writer import (
    MinioObjectStore,
    _put_verified,
    publish_bronze_stream,
)

ROOT = Path(__file__).resolve().parents[3]
DEFAULT_PBF = ROOT / "data/raw/vietnam-261213.osm.pbf"
DEFAULT_RULES = ROOT / "configs/osm/place_tags.yaml"
SOURCE_URL = "https://download.geofabrik.de/asia/vietnam-latest.osm.pbf"
VERSION = "osm-bronze-v1"


def file_hash(path: Path, algorithm="sha256") -> str:
    digest = hashlib.new(algorithm)
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def digest(value) -> str:
    return hashlib.sha256(
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode()
    ).hexdigest()


def atomic_json(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(descriptor, "w") as handle:
            json.dump(value, handle, ensure_ascii=False, sort_keys=True)
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


@contextmanager
def work_lock(work: Path, name: str):
    work.mkdir(parents=True, exist_ok=True)
    with (work / f"{name}.lock").open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def load_rules(path=DEFAULT_RULES) -> dict:
    rules = yaml.safe_load(Path(path).read_text())
    if not isinstance(rules, dict) or not rules.get("rules"):
        raise ValueError("Missing OSM classification rules")
    for rule in rules["rules"]:
        if (
            rule.get("category")
            not in {"attraction", "accommodation", "food_and_drink"}
            or not re.fullmatch(r"[a-z_]+", rule.get("key", ""))
            or not rule.get("values")
        ):
            raise ValueError("Invalid OSM classification rule")
    return rules


def classify(tags: dict, rules: dict):
    if any(key in tags for key in rules["excluded_keys"]):
        return None
    for rule in rules["rules"]:
        value = tags.get(rule["key"])
        if (
            value is not None
            and value not in rules["ignored_values"]
            and ("*" in rule["values"] or value in rule["values"])
        ):
            return rule["category"], value
    return None


def object_store():
    client = Minio(
        os.environ.get("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    return MinioObjectStore(
        client,
        os.environ.get("BRONZE_BUCKET") or "travel-lakehouse",
    )


def check_download() -> dict:
    with urlopen(Request(SOURCE_URL, method="HEAD"), timeout=30) as response:
        return {
            "url": SOURCE_URL,
            "http_status": response.status,
            "content_length": response.headers.get("Content-Length"),
            "last_modified": response.headers.get("Last-Modified"),
        }


def ensure_pbf(path: Path) -> None:
    if path.exists():
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(path.suffix + ".partial")
    with urlopen(SOURCE_URL, timeout=60) as response, partial.open("wb") as handle:
        for block in iter(lambda: response.read(1024 * 1024), b""):
            handle.write(block)
    with urlopen(SOURCE_URL + ".md5", timeout=30) as response:
        expected = response.read(1024).decode().split()[0]
    if file_hash(partial, "md5") != expected:
        raise ValueError("Downloaded PBF checksum differs from Geofabrik")
    subprocess.run(
        ["osmium", "fileinfo", "-e", str(partial), "-F", "pbf"],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    os.replace(partial, path)


def inspect_pbf(path: Path) -> dict:
    if not path.is_file() or not path.stat().st_size:
        raise ValueError(f"Missing nonempty OSM PBF: {path}")
    checksum = file_hash(path)
    info = json.loads(
        subprocess.check_output(
            ["osmium", "fileinfo", "-e", "-j", str(path)],
            text=True,
        )
    )
    data, header = info["data"], info["header"]
    options = header["option"]
    timestamp = options.get("osmosis_replication_timestamp") or options.get("timestamp")
    if (
        header["with_history"]
        or not data["objects_ordered"]
        or data["multiple_versions"]
        or not timestamp
    ):
        raise ValueError(
            "Expected an ordered, timestamped OSM snapshot without history"
        )
    parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("OSM snapshot timestamp requires a timezone")
    if file_hash(path) != checksum:
        raise ValueError("PBF changed during inspection")
    return {
        "input_sha256": checksum,
        "size": path.stat().st_size,
        "snapshot_at": parsed.astimezone(timezone.utc).isoformat(),
        "fileinfo": info,
    }


def _verify_raw(store, key, expected):
    response = store.client.get_object(store.bucket, key)
    digest_ = hashlib.sha256()
    try:
        for block in response.stream(1024 * 1024):
            digest_.update(block)
    finally:
        response.close()
        response.release_conn()
    if digest_.hexdigest() != expected:
        raise ValueError("Archived raw PBF checksum differs")


def raw_snapshot(store, pbf: Path, as_of: datetime) -> dict:
    ensure_pbf(pbf)
    snapshot = inspect_pbf(pbf)
    if datetime.fromisoformat(snapshot["snapshot_at"]) > as_of:
        raise ValueError("PBF source snapshot is later than the run cutoff")
    base = f"bronze/osm/raw/sha256={snapshot['input_sha256']}"
    key, receipt_key = base + "/source.osm.pbf", base + "/snapshot.json"
    saved = store.get(receipt_key)
    if saved is not None:
        receipt = json.loads(saved)
        if receipt["input_sha256"] != snapshot["input_sha256"]:
            raise ValueError("Raw receipt checksum differs")
        _verify_raw(store, key, snapshot["input_sha256"])
        return {**receipt, "status": "already_present"}
    md5_url = (
        f"https://download.geofabrik.de/asia/{pbf.name}.md5"
        if re.fullmatch(r"vietnam-\d{6}\.osm\.pbf", pbf.name)
        else None
    )
    expected = None
    if md5_url:
        with urlopen(md5_url, timeout=30) as response:
            expected = response.read(1024).decode().split()[0]
        if file_hash(pbf, "md5") != expected:
            raise ValueError("Local PBF checksum differs from Geofabrik")
    with pbf.open("rb") as handle:
        store.client.put_object(
            store.bucket,
            key,
            handle,
            snapshot["size"],
            content_type="application/octet-stream",
            metadata={"sha256": snapshot["input_sha256"]},
            part_size=10 * 1024 * 1024,
            num_parallel_uploads=1,
        )
    _verify_raw(store, key, snapshot["input_sha256"])
    receipt = {
        **snapshot,
        "raw_key": key,
        "raw_manifest_key": receipt_key,
        "collected_at": as_of.astimezone(timezone.utc).isoformat(),
        "source_url": SOURCE_URL,
        "source_file": pbf.name,
        "geofabrik_md5": expected,
        "license": "ODbL-1.0",
        "attribution": "© OpenStreetMap contributors; extract by Geofabrik",
    }
    _put_verified(
        store,
        receipt_key,
        json.dumps(
            receipt,
            sort_keys=True,
            ensure_ascii=False,
        ).encode(),
        "application/json",
    )
    return {**receipt, "status": "written"}


def extraction_identity(raw: dict, rules_path: Path) -> str:
    return digest(
        {
            "input_sha256": raw["input_sha256"],
            "rules_sha256": file_hash(rules_path),
            "adapter_version": VERSION,
            "sources": {
                p.name: file_hash(p)
                for p in (
                    Path(__file__),
                    Path(__file__).with_name("osm_extract.py"),
                    Path(__file__).with_name("adapters.py"),
                    Path(__file__).with_name("bronze_writer.py"),
                )
            },
            "dependencies": {
                name: importlib.metadata.version(name)
                for name in ("osmium", "shapely", "pyarrow")
            },
        }
    )


def filtered_snapshot(pbf: Path, raw: dict, work: Path, rules_path: Path) -> dict:
    identity = extraction_identity(raw, rules_path)
    folder = work / identity
    folder.mkdir(parents=True, exist_ok=True)
    output, receipt_file = folder / "filtered.osm.pbf", folder / "filtered.json"
    if receipt_file.exists():
        receipt = json.loads(receipt_file.read_text())
        if output.is_file() and file_hash(output) == receipt["filtered_sha256"]:
            return {**receipt, "status": "already_present"}
        raise ValueError(
            "Filtered PBF missing or corrupt; remove its receipt before refiltering"
        )
    rules = load_rules(rules_path)
    expressions = folder / "tags-filter.txt"
    expressions.write_text(
        "\n".join(
            f"nwr/{r['key']}"
            + ("" if "*" in r["values"] else "=" + ",".join(r["values"]))
            for r in rules["rules"]
        )
        + "\n"
    )
    temporary = folder / "filtered.partial.osm.pbf"
    subprocess.run(
        [
            "osmium",
            "tags-filter",
            str(pbf),
            "-e",
            str(expressions),
            "-o",
            str(temporary),
            "--overwrite",
            "--output-header=osmosis_replication_timestamp="
            + raw["snapshot_at"].replace("+00:00", "Z"),
        ],
        check=True,
    )
    if file_hash(pbf) != raw["input_sha256"]:
        raise ValueError("PBF changed while filtering")
    info = json.loads(
        subprocess.check_output(
            ["osmium", "fileinfo", "-e", "-j", str(temporary)],
            text=True,
        )
    )
    os.replace(temporary, output)
    receipt = {
        "identity": identity,
        "filtered_path": str(output),
        "filtered_sha256": file_hash(output),
        "filtered_fileinfo": info,
        "input_sha256": raw["input_sha256"],
        "rules_sha256": file_hash(rules_path),
    }
    atomic_json(receipt_file, receipt)
    return {**receipt, "status": "written"}


def publish_osm(
    store,
    raw: dict,
    filtered: dict,
    work: Path,
    rules_path: Path,
    *,
    batch_size=10_000,
    fail_after_shard=None,
) -> dict:
    from .osm_extract import bronze_batches

    identity = extraction_identity(raw, rules_path)
    if identity != filtered["identity"]:
        raise ValueError("OSM extraction rules/code changed after filtering")
    manifest_key = f"bronze/_manifests/osm/b_osm_{identity}.json"
    existing = store.get(manifest_key)
    counters = {}
    metadata = {
        "snapshot_at": raw["snapshot_at"],
        "raw_key": raw["raw_key"],
        "raw_manifest_key": raw["raw_manifest_key"],
        "raw_manifest_sha256": hashlib.sha256(
            store.get(raw["raw_manifest_key"])
        ).hexdigest(),
        "filtered_sha256": filtered["filtered_sha256"],
        "rules_sha256": file_hash(rules_path),
        "extraction_version": identity,
        "extraction_counts": counters,
        "license": raw["license"],
        "attribution": raw["attribution"],
    }
    if not existing:
        path = Path(filtered["filtered_path"])
        if file_hash(path) != filtered["filtered_sha256"]:
            raise ValueError("Filtered snapshot checksum differs before extraction")
    batches = (
        ()
        if existing
        else bronze_batches(
            Path(filtered["filtered_path"]),
            raw,
            load_rules(rules_path),
            identity,
            work,
            counters,
            batch_size,
        )
    )
    report = publish_bronze_stream(
        store,
        batches,
        source_id="osm",
        record_type="place",
        batch_id=f"b_osm_{identity}",
        input_sha256=raw["input_sha256"],
        ingested_at=raw["collected_at"],
        metadata=metadata,
        fail_after_shard=fail_after_shard,
    )
    atomic_json(work / identity / "bronze.json", report)
    return report
