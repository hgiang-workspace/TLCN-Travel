"""Adapt one complete native Open-Meteo capture; no network or storage writes."""

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .open_meteo_capture import validate_plan, validate_response
from .open_meteo_request import DAILY
from .tripadvisor import BronzeRow, batch_id_for, canonical_json

SOURCE_ID = "open_meteo"
RECORD_TYPE = "daily_weather_api_v1"
VERSION = "open-meteo-archive-bronze-v1"


def sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _utc_timestamp(value: str) -> None:
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() != timedelta(0):
        raise ValueError("Capture timestamp must explicitly use UTC")


def _snapshot_files(run: Path) -> dict[str, bytes]:
    files = {}
    for path in sorted(run.rglob("*.json")):
        if not path.resolve().is_relative_to(run):
            raise ValueError("Capture evidence path escapes its run directory")
        files[path.relative_to(run).as_posix()] = path.read_bytes()
    return files


def _load(raw: dict[str, bytes], name: str) -> dict:
    if name not in raw:
        raise ValueError(f"Missing capture evidence: {name}")
    value = json.loads(raw[name].decode("utf-8-sig"))
    if not isinstance(value, dict):
        raise ValueError(f"Capture evidence must be an object: {name}")
    return value


def _verify_origin(raw: dict[str, bytes], folder: str, receipt: dict) -> None:
    if receipt.get("reused") is not True:
        return
    name = f"{folder}/origin-receipt.json"
    origin = _load(raw, name)
    if sha256(raw[name]) != receipt.get("origin_receipt_sha256"):
        raise ValueError("Reused origin receipt hash differs from captured evidence")
    for key in (
        "location_label_raw", "response_sha256", "retrieved_at_utc", "final_url",
        "http_status", "response_verified", "validation",
    ):
        if origin.get(key) != receipt.get(key):
            raise ValueError("Reused response context differs from origin receipt")


@dataclass(frozen=True)
class ArchiveSnapshot:
    run: Path
    files: tuple[dict, ...]
    manifest: dict
    points: tuple[dict, ...]
    inventory: dict


def inspect_archive(run_directory: str | Path) -> ArchiveSnapshot:
    """Revalidate native bodies and metadata instead of trusting capture flags."""
    run = Path(run_directory).resolve(strict=True)
    if not run.is_dir():
        raise ValueError("Expected one capture run directory")
    raw = _snapshot_files(run)
    plan = _load(raw, "request-plan.json")
    summary = _load(raw, "summary.json")
    validate_plan(plan, summary.get("plan_id"))
    count = plan["request_count"]
    if (
        summary.get("mode") != "CAPTURE" or summary.get("complete") is not True
        or summary.get("interrupted") is not False
        or summary.get("requested_count") != count
        or summary.get("captured_count") != count
        or summary.get("plan_report_sha256") != sha256(raw["request-plan.json"])
        or not isinstance(summary.get("items"), list)
        or len(summary["items"]) != count
    ):
        raise ValueError("Expected a complete, reconciled native capture run")
    folders = {name.split("/")[0] for name in raw if "/" in name}
    if folders != {f"point_{i:04d}" for i in range(1, count + 1)}:
        raise ValueError("Capture point folders differ from request PLAN")

    points = []
    reused = 0
    for index, point in enumerate(plan["request_specification"]["points"], 1):
        folder = f"point_{index:04d}"
        request = _load(raw, f"{folder}/request.json")
        receipt = _load(raw, f"{folder}/receipt.json")
        response_name = f"{folder}/response.json"
        response = _load(raw, response_name)
        if (
            request.get("plan_id") != plan["plan_id"]
            or any(request.get(key) != value for key, value in point.items())
            or receipt != summary["items"][index - 1]
            or receipt.get("status") != "captured"
            or receipt.get("response_verified") is not True
            or receipt.get("http_status") != 200
            or receipt.get("final_url") != point["request_url"]
            or receipt.get("location_label_raw") != point["location_label_raw"]
            or receipt.get("response_sha256") != sha256(raw[response_name])
        ):
            raise ValueError(f"Capture request/receipt/body mismatch: {folder}")
        _utc_timestamp(request["request_started_at_utc"])
        _utc_timestamp(receipt["retrieved_at_utc"])
        if datetime.fromisoformat(receipt["retrieved_at_utc"]) < (
            datetime.fromisoformat(request["request_started_at_utc"])
        ):
            raise ValueError("Response retrieval predates its request")
        validation = validate_response(response, point["request_parameters"])
        if validation != receipt.get("validation"):
            raise ValueError(f"Stored validation differs from native body: {folder}")
        _verify_origin(raw, folder, receipt)
        reused += int(receipt.get("reused") is True)
        points.append({
            "point": point, "receipt": receipt, "response": response,
            "source_file": response_name,
        })
    if (
        reused != summary.get("reused_count")
        or count - reused != summary.get("downloaded_count")
    ):
        raise ValueError("Reused/downloaded capture counts do not reconcile")

    pins = tuple({"file": name, "sha256": sha256(body)} for name, body in raw.items())
    manifest = {
        "adapter_version": VERSION, "source_id": SOURCE_ID,
        "record_type": RECORD_TYPE, "plan_id": plan["plan_id"], "files": pins,
        "validation_code_sha256": sha256(
            Path(__file__).with_name("open_meteo_capture.py").read_bytes()
        ),
    }
    if _snapshot_files(run) != raw:
        raise ValueError("Capture files changed during validation")
    return ArchiveSnapshot(run, pins, manifest, tuple(points), {
        "point_count": count,
        "row_count": count * plan["expected_days_per_point"],
        "days_per_point": plan["expected_days_per_point"],
        "first_date": plan["start_date"], "last_date": plan["end_date"],
        "request_context_verified": True, "source_units_verified": True,
        "date_timezone_verified": True, "geography_mapping_applied": False,
        "model_verification_basis": "explicit_request_not_independent_model_audit",
    })


@dataclass(frozen=True)
class WeatherArchiveBatch:
    batch_id: str
    input_sha256: str
    rows: tuple[BronzeRow, ...]
    files: tuple[dict, ...]
    inventory: dict
    source_id: str = SOURCE_ID
    record_type: str = RECORD_TYPE
    nested_field: None = None
    nested_review_count: int = 0
    rejected_records: int = 0

    @property
    def accepted_records(self) -> int:
        return len(self.rows)


def adapt_archive(run_directory: str | Path) -> WeatherArchiveBatch:
    snapshot = inspect_archive(run_directory)
    manifest_bytes = canonical_json(snapshot.manifest).encode("utf-8")
    input_hash = sha256(manifest_bytes)
    batch = batch_id_for(manifest_bytes, SOURCE_ID, VERSION)
    ingested = datetime.now(timezone.utc).isoformat()
    rows = []
    seen_points = set()
    for entry in snapshot.points:
        point, receipt, response = (
            entry["point"], entry["receipt"], entry["response"],
        )
        # An internal request-point key; never a canonical province or station ID.
        point_key = sha256(canonical_json({
            "label": point["location_label_raw"],
            "request_parameters": point["request_parameters"],
        }).encode("utf-8"))
        if point_key in seen_points:
            raise ValueError("Duplicate internal request-point key")
        seen_points.add(point_key)
        response_context = {
            key: value for key, value in response.items() if key != "daily"
        }
        response_context.update({
            "response_sha256": receipt["response_sha256"],
            "retrieved_at_utc": receipt["retrieved_at_utc"],
            "validation": receipt["validation"],
        })
        for day_index, day in enumerate(response["daily"]["time"]):
            payload = {
                "adapter_version": VERSION, "source_point_key": point_key,
                "location_label_raw": point["location_label_raw"],
                "request_context": point, "response_context": response_context,
                "source_api_day": {
                    "date": day,
                    **{field: response["daily"][field][day_index] for field in DAILY},
                },
                "source_array_index": day_index, "input_sha256": input_hash,
                "input_manifest": snapshot.manifest if not rows else None,
                "geography_mapping_applied": False,
            }
            serialized = canonical_json(payload)
            rows.append(BronzeRow(
                source_row_index=len(rows), source_id=SOURCE_ID,
                record_type=RECORD_TYPE,
                source_record_id=(
                    f"api:{point_key}:{receipt['response_sha256']}:{day_index}"
                ),
                source_uri=point["request_url"], batch_id=batch,
                ingested_at=ingested,
                source_collected_at_raw=receipt["retrieved_at_utc"],
                source_file=entry["source_file"],
                payload_hash=sha256(serialized.encode("utf-8")),
                payload_json=serialized,
            ))
    if len(rows) != snapshot.inventory["row_count"]:
        raise ValueError("Native daily arrays/Bronze count mismatch")
    current = _snapshot_files(snapshot.run)
    if tuple({"file": name, "sha256": sha256(body)} for name, body in (
        current.items()
    )) != snapshot.files:
        raise ValueError("Capture files changed after validation")
    return WeatherArchiveBatch(
        batch, input_hash, tuple(rows), snapshot.files, snapshot.inventory,
    )
