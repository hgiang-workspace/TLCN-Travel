"""Incremental native weather history with the repository's existing capture tools."""

import json
import time
from dataclasses import asdict
from datetime import timedelta
from pathlib import Path

import dagster as dg

from orchestration.dagster.jobs import _run_gold_plan
from orchestration.dagster.vexere_assets import GEOGRAPHY_KEYS, read_catalog, run_cutoff
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.ingestion import weather_history as history
from travel_intelligence.ingestion.bronze_read import pin_bronze_objects
from travel_intelligence.ingestion.bronze_writer import publish_bronze
from travel_intelligence.ingestion.osm import object_store

ROOT = Path(__file__).resolve().parents[2]
BRONZE_KEY = dg.AssetKey(history.BRONZE_KEY)
SILVER_KEY = dg.AssetKey(history.SILVER_KEY)
SCOPE_CONFIG = {
    "start_date": dg.Field(str, default_value=""),
    "end_date": dg.Field(str, default_value=""),
    "province_ids": dg.Field([str], default_value=[]),
    "as_of": dg.Field(str, default_value=""),
}


@dg.asset(
    key=BRONZE_KEY,
    deps=[*GEOGRAPHY_KEYS, dg.AssetKey(["iceberg", "silver_v2", "weather_daily"])],
    group_name="weather_history",
    config_schema={
        **SCOPE_CONFIG,
        "interval_seconds": dg.Field(float, default_value=15.0),
        "timeout_seconds": dg.Field(float, default_value=60.0),
    },
)
def weather_history_bronze(context: dg.AssetExecutionContext):
    config = context.op_config
    if (
        not 1 <= config["interval_seconds"] <= 3600
        or not 0 < config["timeout_seconds"] <= 120
    ):
        raise dg.Failure("Invalid weather interval/timeout")
    cutoff = run_cutoff(context)
    database, store = TrinoDatabase(ApiSettings.from_env()), object_store()
    geography, catalog = read_catalog(database)
    targets = history.targets_from_catalog(catalog, config["province_ids"])
    coordinate_hash = history.fingerprint(history.COORDINATES.read_text())
    pins, prior = history.capture_index(
        cutoff, instance=context.instance, current_run_id=context.run_id
    )
    scope = history.scope_for(
        cutoff, config["start_date"], config["end_date"], config["province_ids"]
    )
    if prior and not config["start_date"]:
        scope["start_date"] = min(scope["start_date"], prior["coverage_start_date"])
    scope["coverage_start_date"] = min(
        scope["start_date"],
        prior["coverage_start_date"] if prior else scope["start_date"],
    )
    existing = history.covered_keys(database, scope)
    expected = history.expected_keys(targets, scope)
    captures = list(pins)
    cached = {
        history.row_key(r)
        for r in history.read_history(store, pins, catalog, scope, cutoff)
    }
    legacy_snapshot = None

    def record_capture(pin, status, count, run_directory=None):
        context.log_event(
            dg.AssetMaterialization(
                asset_key=BRONZE_KEY,
                metadata={
                    "contract": history.CONTRACT,
                    "scope": dg.MetadataValue.json(scope),
                    "status": status,
                    "input_pin": dg.MetadataValue.json(asdict(pin)),
                    "manifest_key": pin.manifest_key,
                    "dagster/row_count": count,
                    "rows_updated": count if status == "published" else 0,
                    "geography_snapshots": dg.MetadataValue.json(geography),
                    "coordinate_fingerprint": coordinate_hash,
                    "capture_directory": run_directory,
                    "legacy_silver_snapshot": legacy_snapshot,
                },
            )
        )

    if expected - existing - cached:
        legacy, legacy_snapshot = history.legacy_inputs(database, store, scope, targets)
        for pin in legacy:
            if pin in captures:
                continue
            recovered = history.read_history(store, (pin,), catalog, scope, cutoff)
            if not recovered:
                continue
            captures.append(pin)
            cached.update(history.row_key(r) for r in recovered)
            record_capture(pin, "reused", len(recovered))
    context.log.info(
        "Weather %s → %s: %s provinces, %s expected days, %s in Silver, %s cached, %s missing",
        scope["start_date"],
        scope["end_date"],
        len(targets),
        len(expected),
        len(expected & existing),
        len((expected - existing) & cached),
        len(expected - existing - cached),
    )
    requests, updated, last_request = 0, 0, None
    available_through = None
    root = Path(context.instance.storage_directory()) / "weather_history"
    for index, target in enumerate(targets, 1):
        days = [
            key[-1]
            for key in expected - existing - cached
            if key[0] == target["province_id"]
        ]
        for first, last in history.request_windows(days):
            if available_through is not None:
                last = min(last, available_through)
            if first > last:
                continue
            existing |= history.covered_keys(database, scope)
            if not any(
                key[0] == target["province_id"] and first <= key[-1] <= last
                for key in expected - existing - cached
            ):
                continue
            batch = None
            for attempt in range(2):
                if last_request is not None:
                    time.sleep(
                        max(
                            0,
                            config["interval_seconds"]
                            - (time.monotonic() - last_request),
                        )
                    )
                last_request = time.monotonic()
                context.log.info(
                    "[%s/%s] %s: missing %s → %s",
                    index,
                    len(targets),
                    target["location_label_raw"],
                    first,
                    last,
                )
                requests += 1
                try:
                    batch, receipt = history.collect(
                        target,
                        first,
                        last,
                        cutoff,
                        root,
                        interval=config["interval_seconds"],
                        timeout=config["timeout_seconds"],
                    )
                    break
                except history.WeatherCaptureError as error:
                    prefix = history.available_prefix(error.summary)
                    if (
                        prefix is not None
                        and prefix >= cutoff.date() - timedelta(days=7)
                        and attempt == 0
                    ):
                        available_through = min(available_through or prefix, prefix)
                        last = min(last, prefix)
                        context.log.warning(
                            "ERA5 has a trailing NULL tail; request only through %s, later dates remain missing",
                            prefix,
                        )
                        if first > last:
                            break
                        continue
                    raise dg.Failure(
                        str(error),
                        metadata={
                            "status": "paused_access_denied"
                            if error.status in {403, 429}
                            else "capture_failed",
                            "capture_directory": error.summary["run_directory"],
                            "requests": requests,
                            "missing_days": len(expected - existing - cached),
                            "published_rows": updated,
                        },
                    ) from error
            if batch is None:
                continue
            if (
                read_catalog(database)[0] != geography
                or history.fingerprint(history.COORDINATES.read_text())
                != coordinate_hash
            ):
                raise dg.Failure("Weather geography/coordinate inputs changed; retry")
            publication = publish_bronze(store, batch, ingest_date=cutoff.date())
            (pin,) = pin_bronze_objects(store, [publication.manifest_key])
            recovered = history.read_history(store, (pin,), catalog, scope, cutoff)
            cached.update(history.row_key(r) for r in recovered)
            if pin not in captures:
                captures.append(pin)
            updated += publication.row_count if publication.status == "published" else 0
            record_capture(
                pin, publication.status, publication.row_count, receipt["run_directory"]
            )
    missing = expected - existing - cached
    if not requests:
        context.log.info("Thành công, không có dữ liệu mới được cập nhật")
    if missing:
        context.log.warning("%s weather point-days remain missing", len(missing))
    return dg.MaterializeResult(
        data_version=dg.DataVersion(
            history.fingerprint(
                {
                    "pins": [asdict(p) for p in captures],
                    "scope": scope,
                    "coordinates": coordinate_hash,
                }
            )
        ),
        metadata={
            "contract": history.CONTRACT,
            "scope": dg.MetadataValue.json(scope),
            "status": "incomplete" if missing else "complete",
            "requests": requests,
            "rows_updated": updated,
            "dagster/row_count": len(expected & cached),
            "missing_days": len(missing),
            "observed_available_through": available_through.isoformat()
            if available_through
            else None,
            "geography_snapshots": dg.MetadataValue.json(geography),
            "coordinate_fingerprint": coordinate_hash,
            "legacy_silver_snapshot": legacy_snapshot,
        },
    )


@dg.asset(
    key=SILVER_KEY,
    deps=[BRONZE_KEY, *GEOGRAPHY_KEYS],
    group_name="weather_history",
    config_schema=SCOPE_CONFIG,
    metadata={"table_name": history.TABLE},
)
def weather_history_silver(context: dg.AssetExecutionContext):
    command = [
        "spark-submit",
        "--driver-memory",
        "768m",
        str(ROOT / "scripts/silver/load_weather_history.py"),
        "--as-of",
        run_cutoff(context).isoformat(),
        "--run-id",
        context.run_id,
        "--execute-writes",
    ]
    for field in ("start_date", "end_date"):
        if context.op_config[field]:
            command.extend(["--" + field.replace("_", "-"), context.op_config[field]])
    for pid in context.op_config["province_ids"]:
        command.extend(["--province-id", pid])
    result = _run_gold_plan(context, command, 3600)
    if result.returncode or not result.stdout.strip():
        raise dg.Failure(
            "Weather history Silver failed; inspect Spark logs before retrying"
        )
    report = json.loads(result.stdout.strip().splitlines()[-1])
    if report["status"] == "skipped":
        context.log.info("Thành công, không có dữ liệu mới được cập nhật")
    if report["missing_days_after"]:
        context.log.warning(
            "%s weather point-days remain missing", report["missing_days_after"]
        )
    return dg.MaterializeResult(
        data_version=dg.DataVersion(report["input_version"]),
        metadata={
            **{
                k: report[k]
                for k in (
                    "status",
                    "rows_updated",
                    "snapshot_id",
                    "input_version",
                    "missing_days_after",
                )
            },
            "dagster/row_count": report["row_counts"]["weather_history"],
            "input_pins": dg.MetadataValue.json(report["input_pins"]),
            "scope": dg.MetadataValue.json(report["scope"]),
        },
    )


WEATHER_HISTORY_ASSETS = [weather_history_bronze, weather_history_silver]
weather_history_pipeline = dg.define_asset_job(
    "weather_history_pipeline",
    selection=dg.AssetSelection.assets(BRONZE_KEY, SILVER_KEY),
    executor_def=dg.in_process_executor,
)
