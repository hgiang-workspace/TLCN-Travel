"""Collect missing daily search-interest dates and append finalized Silver rows."""

import json
from dataclasses import asdict
from pathlib import Path

import dagster as dg

from orchestration.dagster.jobs import _run_gold_plan
from orchestration.dagster.vexere_assets import GEOGRAPHY_KEYS, read_catalog, run_cutoff
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.ingestion import google_trends_daily as daily
from travel_intelligence.ingestion.bronze_read import pin_bronze_objects
from travel_intelligence.ingestion.bronze_writer import publish_bronze
from travel_intelligence.ingestion.google_trends import (
    GoogleTrendsAccessDenied,
    PytrendsClient,
)
from travel_intelligence.ingestion.osm import object_store

ROOT = Path(__file__).resolve().parents[2]
BRONZE_KEY = dg.AssetKey(daily.BRONZE_KEY)
SILVER_KEY = dg.AssetKey(daily.SILVER_KEY)
SCOPE_CONFIG = {
    "start_date": dg.Field(str, default_value=""),
    "end_date": dg.Field(str, default_value=""),
    "province_ids": dg.Field([str], default_value=[]),
    "as_of": dg.Field(str, default_value=""),
}


@dg.asset(
    key=BRONZE_KEY,
    deps=GEOGRAPHY_KEYS,
    group_name="google_trends_daily",
    config_schema={
        **SCOPE_CONFIG,
        "interval_seconds": dg.Field(float, default_value=15.0),
        "max_attempts": dg.Field(int, default_value=3),
    },
)
def google_trends_bronze(context: dg.AssetExecutionContext):
    cutoff = run_cutoff(context)
    config = context.op_config
    if config["interval_seconds"] < 5 or not 1 <= config["max_attempts"] <= 5:
        raise dg.Failure(
            "interval_seconds must be >=5 and max_attempts between 1 and 5"
        )
    scope = daily.scope_for(
        cutoff, config["start_date"], config["end_date"], config["province_ids"]
    )
    database, store = TrinoDatabase(ApiSettings.from_env()), object_store()
    geo_pins, catalog = read_catalog(database)
    targets = daily.targets_from_catalog(catalog, scope["province_ids"])
    pins, prior_scope = daily.capture_index(
        cutoff, instance=context.instance, current_run_id=context.run_id
    )
    if prior_scope and not config["start_date"]:
        scope["start_date"] = min(
            scope["start_date"], prior_scope["coverage_start_date"]
        )
    scope["coverage_start_date"] = min(
        scope["start_date"],
        prior_scope["coverage_start_date"] if prior_scope else scope["start_date"],
    )
    expected = daily.expected_keys(targets, scope)
    existing = daily.covered_keys(database, scope)
    cached, quality = daily.read_daily(store, pins, catalog, scope, cutoff)
    cached_keys = {daily.row_key(r) for r in cached}
    missing_before = expected - existing - cached_keys
    context.log.info(
        "Daily scope %s → %s: %s provinces, %s expected days, %s in Silver, %s cached, %s missing",
        scope["start_date"],
        scope["end_date"],
        len(targets),
        len(expected),
        len(expected & existing),
        len((expected - existing) & cached_keys),
        len(missing_before),
    )
    client = PytrendsClient(
        config["interval_seconds"], config["max_attempts"], 30, stop_on_denied=True
    )
    captures, raw_updated, requests, no_data = list(pins), 0, 0, []
    for index, target in enumerate(targets, 1):
        missing = expected - existing - cached_keys
        days = [key[-1] for key in missing if key[0] == target["province_id"]]
        for first, last in daily.request_windows(days):
            # Recheck after another writer may have filled this province.
            existing |= daily.covered_keys(database, scope)
            needed = {
                key
                for key in expected - existing - cached_keys
                if key[0] == target["province_id"] and first <= key[-1] <= last
            }
            if not needed:
                continue
            context.log.info(
                "[%s/%s] %s: %s missing dates, request %s → %s",
                index,
                len(targets),
                target["name"],
                len(needed),
                first,
                last,
            )
            try:
                requests += 1
                batch = daily.collect(target, first, last, cutoff, client)
            except GoogleTrendsAccessDenied as error:
                raise dg.Failure(
                    str(error),
                    metadata={
                        "status": "paused_access_denied",
                        "requests": requests,
                        "published_rows": raw_updated,
                        "missing_days": len(expected - existing - cached_keys),
                    },
                ) from error
            except ValueError as error:
                if "No timeline data" not in str(error):
                    raise
                context.log.warning(
                    "%s: no source data; dates remain missing", target["name"]
                )
                no_data.append(target["province_id"])
                continue
            if read_catalog(database)[0] != geo_pins:
                raise dg.Failure(
                    "Geography changed during collection; rerun with the current catalog"
                )
            publication = publish_bronze(store, batch, ingest_date=cutoff.date())
            (pin,) = pin_bronze_objects(store, [publication.manifest_key])
            captured, _ = daily.read_daily(store, (pin,), catalog, scope, cutoff)
            cached_keys.update(daily.row_key(r) for r in captured)
            if pin not in captures:
                captures.append(pin)
            updated = publication.row_count if publication.status == "published" else 0
            raw_updated += updated
            # Per-query materializations survive a later rate-limit or interruption.
            context.log_event(
                dg.AssetMaterialization(
                    asset_key=BRONZE_KEY,
                    metadata={
                        "contract": daily.CONTRACT,
                        "scope": dg.MetadataValue.json(scope),
                        "status": publication.status,
                        "manifest_key": publication.manifest_key,
                        "input_pin": dg.MetadataValue.json(asdict(pin)),
                        "dagster/row_count": publication.row_count,
                        "rows_updated": updated,
                        "geography_snapshots": dg.MetadataValue.json(geo_pins),
                    },
                )
            )
    remaining = expected - existing - cached_keys
    if not missing_before:
        context.log.info("Thành công, không có dữ liệu mới được cập nhật")
    if remaining:
        context.log.warning(
            "%s daily keys still lack finalized source data", len(remaining)
        )
    return dg.MaterializeResult(
        data_version=dg.DataVersion(
            daily.fingerprint({"pins": daily.pins_metadata(captures), "scope": scope})
        ),
        metadata={
            "contract": daily.CONTRACT,
            "scope": dg.MetadataValue.json(scope),
            "status": "incomplete" if remaining else "complete",
            "rows_updated": raw_updated,
            "dagster/row_count": len(expected & cached_keys),
            "requests": requests,
            "missing_days": len(remaining),
            "no_data_provinces": dg.MetadataValue.json(no_data),
            "quality": dg.MetadataValue.json(quality),
            "geography_snapshots": dg.MetadataValue.json(geo_pins),
        },
    )


@dg.asset(
    key=SILVER_KEY,
    deps=[BRONZE_KEY, *GEOGRAPHY_KEYS],
    group_name="google_trends_daily",
    config_schema=SCOPE_CONFIG,
    metadata={"table_name": daily.TABLE},
)
def google_trends_silver(context: dg.AssetExecutionContext):
    cutoff = run_cutoff(context)
    command = [
        "spark-submit",
        "--driver-memory",
        "768m",
        str(ROOT / "scripts/silver/load_google_trends_daily.py"),
        "--as-of",
        cutoff.isoformat(),
        "--run-id",
        context.run_id,
        "--execute-writes",
    ]
    for key in ("start_date", "end_date"):
        if context.op_config[key]:
            command.extend(["--" + key.replace("_", "-"), context.op_config[key]])
    for province in context.op_config["province_ids"]:
        command.extend(["--province-id", province])
    completed = _run_gold_plan(context, command, 3600)
    if completed.returncode or not completed.stdout.strip():
        raise dg.Failure(
            "Daily Trends Silver failed; inspect Spark logs before retrying"
        )
    report = json.loads(completed.stdout.strip().splitlines()[-1])
    if report["status"] == "skipped":
        context.log.info("Thành công, không có dữ liệu mới được cập nhật")
    if report["missing_days_after"]:
        context.log.warning("%s days remain missing", report["missing_days_after"])
    return dg.MaterializeResult(
        data_version=dg.DataVersion(report["input_version"]),
        metadata={
            **{
                key: report[key]
                for key in [
                    "status",
                    "rows_updated",
                    "snapshot_id",
                    "input_version",
                    "missing_days_after",
                ]
            },
            "dagster/row_count": report["row_counts"]["google_trends_daily"],
            "input_pins": dg.MetadataValue.json(report["input_pins"]),
            "scope": dg.MetadataValue.json(report["scope"]),
            "quality": dg.MetadataValue.json(report["quality"]),
        },
    )


GOOGLE_TRENDS_ASSETS = [google_trends_bronze, google_trends_silver]
collect_google_trends_daily = dg.define_asset_job(
    "collect_google_trends_daily",
    selection=dg.AssetSelection.assets(BRONZE_KEY),
    executor_def=dg.in_process_executor,
)
load_google_trends_daily = dg.define_asset_job(
    "load_google_trends_daily",
    selection=dg.AssetSelection.assets(SILVER_KEY),
    executor_def=dg.in_process_executor,
)
google_trends_daily_pipeline = dg.define_asset_job(
    "google_trends_daily_pipeline",
    selection=dg.AssetSelection.assets(BRONZE_KEY, SILVER_KEY),
    executor_def=dg.in_process_executor,
)
