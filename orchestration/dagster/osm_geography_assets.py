"""Gold geographic relationships from materialized reference tables and OSM."""

import json
from datetime import datetime
from zoneinfo import ZoneInfo

import dagster as dg

from orchestration.dagster.jobs import _run_gold_plan
from orchestration.dagster.osm_assets import OSM_KEYS, ROOT

GEO_TABLES = ("destination_boundary", "osm_place_destination")
BOUNDARY, ASSIGNMENT = [dg.AssetKey(["iceberg", "gold_v2", t]) for t in GEO_TABLES]
REFERENCES = [
    dg.AssetKey(["iceberg", "gold_v2", t]) for t in ("province", "destination")
]


def geography_asset(key, stage, upstream):
    @dg.asset(
        key=key,
        group_name="osm_geography",
        deps=[*REFERENCES, *upstream],
        config_schema={"as_of": dg.Field(str, default_value="")},
        metadata={"table_name": "travel.gold_v2." + key.path[-1]},
    )
    def run(context: dg.AssetExecutionContext):
        stats = context.instance.get_run_stats(context.run_id)
        when = (
            context.op_config["as_of"]
            or datetime.fromtimestamp(
                stats.start_time, ZoneInfo("Asia/Ho_Chi_Minh")
            ).isoformat()
        )
        command = [
            "spark-submit",
            "--driver-memory",
            "768m",
            "--executor-memory",
            "768m",
            str(ROOT / "scripts/gold/load_osm_geography.py"),
            "--stage",
            stage,
            "--as-of",
            when,
        ]
        completed = _run_gold_plan(context, command, 7200)
        if completed.returncode or not completed.stdout.strip():
            raise dg.Failure(f"Geography {stage} failed. See Spark logs.")
        result = json.loads(completed.stdout.strip().splitlines()[-1])
        if result["status"] == "skipped":
            context.log.info("Thành công, không có dữ liệu mới được cập nhật")
        return dg.Output(
            result,
            metadata={
                "status": result["status"],
                "rows_updated": result["rows_updated"],
                "as_of": when,
                "snapshot_id": result["snapshot_id"],
                "report": dg.MetadataValue.json(result),
            },
            data_version=dg.DataVersion(result["data_version"]),
        )

    return run


GEOGRAPHY_ASSETS = [
    geography_asset(BOUNDARY, "boundary", [OSM_KEYS[0]]),
    geography_asset(ASSIGNMENT, "assignment", [BOUNDARY, OSM_KEYS[-1]]),
]
osm_geography_pipeline = dg.define_asset_job(
    "osm_geography_pipeline",
    selection=dg.AssetSelection.assets(*GEOGRAPHY_ASSETS),
    executor_def=dg.in_process_executor,
)
load_osm_geographic_assignment = dg.define_asset_job(
    "load_osm_geographic_assignment",
    selection=dg.AssetSelection.assets(ASSIGNMENT),
    executor_def=dg.in_process_executor,
)
