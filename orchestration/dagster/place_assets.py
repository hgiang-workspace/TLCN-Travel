"""Simple Silver places from already published Bronze, without custom versions."""

import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg

from orchestration.dagster.jobs import _run_gold_plan

ROOT = Path(__file__).resolve().parents[2]
TABLES = ("tripadvisor_place", "tripadvisor_review", "foody_places")
TIKTOK_TABLES = ("tiktok_videos", "tiktok_comments")
BOOKING_TABLES = ("booking_place",)
PLACE_KEYS = {
    table: dg.AssetKey(["iceberg", "silver_v2", table])
    for table in (*TABLES, *TIKTOK_TABLES, *BOOKING_TABLES)
}
REFERENCES = [
    dg.AssetKey(["iceberg", "gold_v2", t]) for t in ("province", "destination")
]


def place_asset(table):
    upstream = [dg.AssetKey("bronze_ingestion"), *REFERENCES]
    if table == "tripadvisor_review":
        upstream.append(PLACE_KEYS["tripadvisor_place"])
    if table == "tiktok_comments":
        upstream.append(PLACE_KEYS["tiktok_videos"])

    @dg.asset(
        key=PLACE_KEYS[table],
        group_name="silver_v2_places",
        deps=upstream,
        config_schema={
            "manifest_keys": dg.Field([str], default_value=[]),
            "as_of": dg.Field(str, default_value=""),
            "bronze_run_id": dg.Field(str, default_value=""),
        },
        metadata={"table_name": f"travel.silver_v2.{table}"},
    )
    def run(context: dg.AssetExecutionContext):
        source = (
            "tiktok"
            if table in TIKTOK_TABLES
            else (
                "booking"
                if table in BOOKING_TABLES
                else ("foody" if table == "foody_places" else "tripadvisor")
            )
        )
        command = [
            "spark-submit",
            "--driver-memory",
            "768m",
            str(ROOT / "scripts/silver/load_places.py"),
            "--source",
            source,
            "--table",
            table,
            "--execute-writes",
            *[f"--manifest-key={key}" for key in context.op_config["manifest_keys"]],
        ]
        start = context.instance.get_run_stats(context.run_id).start_time
        cutoff = (
            context.op_config["as_of"]
            or (
                datetime.fromtimestamp(start, ZoneInfo("Asia/Ho_Chi_Minh"))
                if start is not None
                else datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
            ).isoformat()
        )
        command.extend(["--as-of", cutoff])
        if context.op_config["bronze_run_id"]:
            command.extend(["--bronze-run-id", context.op_config["bronze_run_id"]])
        completed = _run_gold_plan(context, command, 3600)
        if completed.returncode or not completed.stdout.strip():
            raise dg.Failure(f"Silver {table} failed; inspect Spark logs before rerun")
        report = json.loads(completed.stdout.strip().splitlines()[-1])
        result = report["writes"][table]
        if result["status"] == "skipped":
            context.log.info("Thành công, không có dữ liệu mới được cập nhật")
        return dg.MaterializeResult(
            metadata={
                "dagster/row_count": result["rows"],
                "rows_updated": result["rows_updated"],
                "status": result["status"],
                "snapshot_id": result["snapshot_id"],
                "quality": dg.MetadataValue.json(report["quality"]),
                "bronze_run_id": report["bronze_run_id"],
                **(
                    {
                        "input_version": report["input_version"],
                        "input_pins": dg.MetadataValue.json(report["input_pins"]),
                        "as_of": report["as_of"],
                    }
                    if source in {"tiktok", "booking"}
                    else {}
                ),
                **(
                    {"stay_context": dg.MetadataValue.json(report["stay_context"])}
                    if source == "booking"
                    else {}
                ),
            }
        )

    return run


PLACE_ASSETS = [place_asset(table) for table in TABLES]
TIKTOK_ASSETS = [place_asset(table) for table in TIKTOK_TABLES]
BOOKING_ASSETS = [place_asset(table) for table in BOOKING_TABLES]
load_booking_places = dg.define_asset_job(
    "load_booking_places",
    selection=dg.AssetSelection.assets(*BOOKING_ASSETS),
    executor_def=dg.in_process_executor,
)
load_tiktok_silver = dg.define_asset_job(
    "load_tiktok_silver",
    selection=dg.AssetSelection.assets(*TIKTOK_ASSETS),
    executor_def=dg.in_process_executor,
)
load_places = dg.define_asset_job(
    "load_places",
    selection=dg.AssetSelection.assets(*PLACE_ASSETS),
    executor_def=dg.in_process_executor,
)
load_tripadvisor_places = dg.define_asset_job(
    "load_tripadvisor_places",
    selection=dg.AssetSelection.assets(
        PLACE_KEYS["tripadvisor_place"], PLACE_KEYS["tripadvisor_review"]
    ),
    executor_def=dg.in_process_executor,
)
load_foody_places = dg.define_asset_job(
    "load_foody_places",
    selection=dg.AssetSelection.assets(PLACE_KEYS["foody_places"]),
    executor_def=dg.in_process_executor,
)
