"""Thin Dagster orchestration for the national OSM PBF → Silver pipeline."""

import json
import shutil
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg

from orchestration.dagster.jobs import _run_gold_plan

ROOT = Path(__file__).resolve().parents[2]
OSM_TABLE_KEY = dg.AssetKey(["iceberg", "silver_v2", "osm_place"])
OSM_KEYS = [
    dg.AssetKey(name)
    for name in (
        "osm_raw_snapshot",
        "osm_filtered_snapshot",
        "osm_bronze",
        "osm_silver",
    )
] + [OSM_TABLE_KEY]
CONFIG = {
    "pbf": dg.Field(str, default_value=str(ROOT / "data/raw/vietnam-261213.osm.pbf")),
    "rules": dg.Field(str, default_value=str(ROOT / "configs/osm/place_tags.yaml")),
    "work_dir": dg.Field(str, default_value="/var/lib/travel-osm"),
    "manifest_key": dg.Field(str, default_value=""),
    "as_of": dg.Field(str, default_value=""),
}


def osm_asset(index, stage):
    key = OSM_KEYS[index]

    @dg.asset(
        key=key,
        deps=[OSM_KEYS[index - 1]] if index else [],
        group_name="osm",
        config_schema=CONFIG,
        metadata={"table_name": "travel.silver_v2.osm_place"} if index == 4 else {},
    )
    def execute(context: dg.AssetExecutionContext) -> dg.Output:
        config = context.op_config
        stats = context.instance.get_run_stats(context.run_id)
        vietnam = ZoneInfo("Asia/Ho_Chi_Minh")
        as_of = (
            config["as_of"]
            or (
                datetime.fromtimestamp(stats.start_time, vietnam)
                if stats.start_time
                else datetime.now(vietnam)
            ).isoformat()
        )
        if index < 3:
            command = [
                sys.executable,
                str(ROOT / "scripts/osm/ingest.py"),
                "--stage",
                stage,
                "--pbf",
                config["pbf"],
            ]
        else:
            submit = shutil.which("spark-submit")
            if not submit:
                raise dg.Failure("Missing Spark runtime for OSM Silver")
            command = [
                submit,
                "--driver-memory",
                "768m",
                str(ROOT / "scripts/silver/load_osm_place.py"),
                "--stage",
                stage,
            ]
            if config["manifest_key"]:
                command += ["--manifest-key", config["manifest_key"]]
        command += [
            "--rules",
            config["rules"],
            "--work-dir",
            config["work_dir"],
            "--as-of",
            as_of,
        ]
        completed = _run_gold_plan(context, command, 7200)
        if completed.returncode or not completed.stdout.strip():
            raise dg.Failure(f"OSM stage {stage} failed; inspect the processing log")
        report = json.loads(completed.stdout.strip().splitlines()[-1])
        write = report.get("write_result", {})
        status = write.get("status") or report.get("status")
        skipped = status in {
            "already_present",
            "already_published",
            "skipped_older_snapshot",
        }
        if skipped:
            context.log.info("Thành công, không có dữ liệu mới được cập nhật")
        version = (
            write.get("data_version")
            or report.get("silver_build_id")
            or report.get("identity")
            or report.get("batch_id")
            or report["input_sha256"]
        )
        metadata = {
            "status": "skipped" if skipped else "written",
            "processing_status": status,
            "rows_updated": 0
            if skipped
            else write.get("rows_updated", report["row_counts"].get("osm_bronze", 0)),
            "as_of": as_of,
            "report": dg.MetadataValue.json(report),
        }
        if index >= 3:
            metadata.update(
                {
                    "input_row_count": report["input_row_count"],
                    "rows_filtered_missing_name": report["rows_filtered_missing_name"],
                    "input_names_filled": report["rows_name_filled"],
                    "table_names_filled": write.get("rows_name_filled", 0),
                    "rows_deleted": write.get("rows_deleted", 0),
                    "dagster/row_count": report["row_counts"]["osm_place"],
                }
            )
        return dg.Output(
            report, metadata=metadata, data_version=dg.DataVersion(version)
        )

    return execute


OSM_ASSETS = [
    osm_asset(index, stage)
    for index, stage in enumerate(
        ("raw", "filter", "bronze", "normalize", "commit"),
    )
]
osm_pipeline = dg.define_asset_job(
    "osm_pipeline",
    selection=dg.AssetSelection.assets(*OSM_ASSETS),
    executor_def=dg.in_process_executor,
    tags={"dagster/max_retries": "0"},
)
ingest_osm_bronze = dg.define_asset_job(
    "ingest_osm_bronze",
    selection=dg.AssetSelection.assets(*OSM_KEYS[:3]),
    executor_def=dg.in_process_executor,
    tags={"dagster/max_retries": "0"},
)
load_osm_silver = dg.define_asset_job(
    "load_osm_silver",
    selection=dg.AssetSelection.assets(*OSM_KEYS[3:]),
    executor_def=dg.in_process_executor,
    tags={"dagster/max_retries": "0"},
)
