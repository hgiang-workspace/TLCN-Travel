"""Materialize dashboard Silver tables through the existing Spark runtime."""

from datetime import datetime
import json
from pathlib import Path
import shutil
from zoneinfo import ZoneInfo

import dagster as dg

from orchestration.dagster.jobs import _run_gold_plan

ASSET_KEYS = {
    "foody_place_observation": dg.AssetKey(["silver", "foody_place"]),
    "google_trend": dg.AssetKey(["iceberg", "silver_v2", "google_trend"]),
    "google_trends_monthly": dg.AssetKey(["iceberg", "silver_v2", "google_trends_monthly"]),
    "tourism_event": dg.AssetKey(["iceberg", "silver_v2", "tourism_event"]),
    "weather_daily": dg.AssetKey(["iceberg", "silver_v2", "weather_daily"]),
    "tiktok_video_reviewed": dg.AssetKey(["iceberg", "silver_v2", "tiktok_video_reviewed"]),
    "tiktok_comment_reviewed": dg.AssetKey(["iceberg", "silver_v2", "tiktok_comment_reviewed"]),
    "vexere_offer": dg.AssetKey(["iceberg", "silver_v2", "vexere_offer"]),
    "vexere_offer_reviewed": dg.AssetKey(["iceberg", "silver_v2", "vexere_offer_reviewed"]),
}

BRONZE_KEY = dg.AssetKey("bronze_ingestion")
SILVER_CONFIG = {
    "manifest_keys": dg.Field([str], default_value=[]),
    "as_of": dg.Field(str, default_value=""),
}
TIKTOK_TABLES = ("tiktok_video_reviewed", "tiktok_comment_reviewed")


def _run_silver_loader(context, loader):
    submit = shutil.which("spark-submit")
    script = Path(__file__).resolve().parents[2] / "scripts" / "silver" / loader
    if not submit or not script.is_file():
        raise dg.Failure(f"Spark runtime or Silver loader missing for {loader}")

    config = context.op_config
    as_of = config["as_of"]
    if not as_of:
        stats = context.instance.get_run_stats(context.run_id)
        vietnam = ZoneInfo("Asia/Ho_Chi_Minh")
        as_of = (
            datetime.fromtimestamp(stats.start_time, vietnam)
            if stats.start_time is not None else datetime.now(vietnam)
        ).isoformat()

    result = _run_gold_plan(context, [
        submit, str(script), "--execute-writes", "--as-of", as_of,
        *[f"--manifest-key={key}" for key in config["manifest_keys"]],
    ], 3600)
    if result.returncode:
        raise dg.Failure(
            f"Silver {loader} failed. See the Spark validation error in the run log."
        )
    lines = result.stdout.strip().splitlines()
    if not lines:
        raise dg.Failure(f"Missing Spark completion report for {loader}")
    return json.loads(lines[-1]), as_of


def _materialization(table, report, write, as_of):
    status = write["status"]
    if status not in {"written", "already_present"} or not write["spark_snapshot_verified"]:
        raise dg.Failure(f"Unverified Silver commit for {table}")
    build_id = report["silver_build_id"]
    total = report["row_counts"][table]
    return dg.MaterializeResult(
        asset_key=ASSET_KEYS[table],
        data_version=dg.DataVersion(build_id),
        metadata={
            "dagster/row_count": total,
            "rows_updated": total if status == "written" else 0,
            "status": status,
            "silver_build_id": build_id,
            "snapshot_id": write["snapshot_id"],
            "bronze_manifests": dg.MetadataValue.json(report["manifest_keys"]),
            "as_of": as_of,
        },
    )


def silver_asset(table, loader):
    @dg.asset(
        key=ASSET_KEYS[table],
        deps=[BRONZE_KEY],
        group_name="silver_v2",
        metadata={"table_name": f"travel.silver_v2.{table}"},
        config_schema=SILVER_CONFIG,
    )
    def materialize_silver(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        report, as_of = _run_silver_loader(context, loader)
        write = report["write_result"]
        if report["target"] != f"travel.silver_v2.{table}":
            raise dg.Failure(f"Unexpected Silver target for {table}")
        materialization = _materialization(table, report, write, as_of)
        if write["status"] == "already_present":
            context.log.info("Thành công, không có dữ liệu mới được cập nhật")
        return materialization

    return materialize_silver


@dg.multi_asset(
    specs=[
        dg.AssetSpec(
            ASSET_KEYS[name],
            deps=[BRONZE_KEY, ASSET_KEYS[TIKTOK_TABLES[0]]] if index else [BRONZE_KEY],
            group_name="silver_v2",
            metadata={"table_name": f"travel.silver_v2.{name}"},
        )
        for index, name in enumerate(TIKTOK_TABLES)
    ],
    config_schema=SILVER_CONFIG,
)
def tiktok_reviewed(context: dg.AssetExecutionContext):
    report, as_of = _run_silver_loader(context, "plan_tiktok_reviewed.py")
    writes = report["write_results"]
    if set(writes) != set(TIKTOK_TABLES):
        raise dg.Failure("Missing verified TikTok Silver outputs")
    materializations = [
        _materialization(table, report, writes[table], as_of)
        for table in TIKTOK_TABLES
    ]
    if all(write["status"] == "already_present" for write in writes.values()):
        context.log.info("Thành công, không có dữ liệu mới được cập nhật")
    yield from materializations


DASHBOARD_SILVER_ASSETS = [
    silver_asset("foody_place_observation", "load_foody_place.py"),
    silver_asset("tourism_event", "load_tourism_event.py"),
    silver_asset("weather_daily", "load_weather_daily.py"),
    silver_asset("google_trends_monthly", "load_google_trends_monthly.py"),
    silver_asset("google_trend", "load_google_trend.py"),
    tiktok_reviewed,
    silver_asset("vexere_offer", "load_vexere_route.py"),
    silver_asset("vexere_offer_reviewed", "plan_vexere.py"),
]

load_dashboard_silver = dg.define_asset_job(
    "load_dashboard_silver",
    selection=dg.AssetSelection.assets(*DASHBOARD_SILVER_ASSETS)
    - dg.AssetSelection.assets(ASSET_KEYS["google_trend"]),
    executor_def=dg.in_process_executor,
)

load_vexere_silver = dg.define_asset_job(
    "load_vexere_silver",
    selection=dg.AssetSelection.assets(ASSET_KEYS["vexere_offer"], ASSET_KEYS["vexere_offer_reviewed"]),
    executor_def=dg.in_process_executor,
)
