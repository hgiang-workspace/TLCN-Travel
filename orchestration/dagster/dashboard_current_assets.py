"""Materialize business-only Gold facts from the new Bronze/Silver pipelines."""

import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg

from orchestration.dagster.jobs import _run_gold_plan
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.gold.dashboard_current import SOURCES, target
from travel_intelligence.ingestion.bronze_selection import (
    metadata_value,
    selection_from_metadata,
)
from travel_intelligence.ingestion.google_trends_daily import (
    BRONZE_KEY as TRENDS_BRONZE,
)
from travel_intelligence.ingestion.weather_history import BRONZE_KEY as WEATHER_BRONZE

ROOT = Path(__file__).resolve().parents[2]
KEYS = {
    kind: dg.AssetKey(["iceberg", "gold_v2", target(kind).rsplit(".", 1)[1]])
    for kind in SOURCES
}
GEOGRAPHY = [
    dg.AssetKey(["iceberg", "gold_v2", n])
    for n in ("province", "destination", "region")
]
BRONZE = {
    "trends": dg.AssetKey(TRENDS_BRONZE),
    "weather": dg.AssetKey(WEATHER_BRONZE),
    "events": dg.AssetKey(["bronze", "tourism_events", "event"]),
    "transport": dg.AssetKey(["bronze", "vexere", "transport_offer"]),
    "foody": dg.AssetKey("bronze_ingestion"),
}


def current_asset(kind):
    silver = dg.AssetKey(["iceberg", "silver_v2", SOURCES[kind]])

    @dg.asset(
        key=KEYS[kind],
        deps=[silver, *GEOGRAPHY, *([BRONZE[kind]] if kind == "trends" else [])],
        group_name="dashboard_current",
        metadata={"table_name": target(kind)},
        config_schema={"as_of": dg.Field(str, default_value="")},
    )
    def materialize(context: dg.AssetExecutionContext):
        start = context.instance.get_run_stats(context.run_id).start_time
        cutoff = (
            context.op_config["as_of"]
            or datetime.fromtimestamp(start, ZoneInfo("Asia/Ho_Chi_Minh")).isoformat()
        )
        as_of = datetime.fromisoformat(cutoff)
        if as_of.utcoffset() is None:
            raise dg.Failure("as_of must include a timezone")
        command = [
            "spark-submit",
            "--driver-memory",
            "768m",
            str(ROOT / "scripts/gold/build_dashboard_current.py"),
            "--table",
            kind,
            "--as-of",
            cutoff,
            "--execute-writes",
        ]
        # Upstream commits made by this same run may be newer than its start time.
        for key in (silver, *GEOGRAPHY):
            records = context.instance.fetch_materializations(
                dg.AssetRecordsFilter(asset_key=key),
                limit=100,
            ).records
            own = next((r for r in records if r.run_id == context.run_id), None)
            if own is not None:
                if kind == "foody" and key == silver:
                    published = context.instance.fetch_materializations(
                        BRONZE[kind],
                        limit=100,
                    ).records
                    producer = next(
                        (r for r in published if r.run_id == context.run_id), None
                    )
                    if producer is not None:
                        used_run = metadata_value(
                            own.asset_materialization.metadata.get("bronze_run_id")
                        )
                        used = next(
                            (r for r in published if r.run_id == used_run), None
                        )
                        expected = selection_from_metadata(
                            "foody",
                            producer.asset_materialization.metadata,
                        )
                        consumed = (
                            selection_from_metadata(
                                "foody",
                                used.asset_materialization.metadata,
                            )
                            if used
                            else None
                        )
                        if (
                            not expected
                            or not consumed
                            or expected.keys != consumed.keys
                        ):
                            raise dg.Failure(
                                "Foody Silver did not consume this run's "
                                "Bronze snapshot. "
                                "Run the Foody Bronze import and load_foody_places in "
                                "separate runs, then build_dashboard_current."
                            )
                sid = own.asset_materialization.metadata.get("snapshot_id")
                if sid is None:
                    raise dg.Failure(
                        f"Upstream {key} did not publish its committed snapshot"
                    )
                table = "travel." + ".".join(key.path[1:])
                command.extend(["--input-snapshot", f"{table}={sid.value}"])
        result = _run_gold_plan(context, command, 3600)
        if result.returncode or not result.stdout.strip():
            raise dg.Failure("Current fact build failed; inspect the Spark log")
        report = json.loads(result.stdout.strip().splitlines()[-1])["reports"][0]
        database = TrinoDatabase(ApiSettings.from_env())
        counts = database.fetch_all(
            f"SELECT count(*) AS n FROM {target(kind)} FOR VERSION AS OF ?",
            [report["snapshot_id"]],
        )
        if counts[0]["n"] != report["row_count"]:
            raise dg.Failure("Trino count differs from committed Spark result")
        if report["status"] == "skipped":
            context.log.info("Thành công, không có dữ liệu mới được cập nhật")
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
                        "input_rows",
                    )
                },
                "dagster/row_count": report["row_count"],
                "trino_verified": True,
                "input_pins": dg.MetadataValue.json(
                    {
                        **report["input_pins"],
                        "snapshots": {
                            table: str(sid)
                            for table, sid in report["input_pins"]["snapshots"].items()
                        },
                    }
                ),
                "quality": dg.MetadataValue.json(report["quality"]),
            },
        )

    return materialize


CURRENT_ASSETS = [current_asset(kind) for kind in SOURCES]
build_dashboard_current = dg.define_asset_job(
    "build_dashboard_current",
    selection=dg.AssetSelection.assets(*KEYS.values()),
    tags={"dagster/max_retries": "0"},
    executor_def=dg.multiprocess_executor.configured({"max_concurrent": 1}),
)
# Select only the new pipelines; legacy source tables stay available as references.
dashboard_current_pipeline = dg.define_asset_job(
    "dashboard_current_pipeline",
    selection=dg.AssetSelection.assets(
        *KEYS.values(),
        *BRONZE.values(),
        *[dg.AssetKey(["iceberg", "silver_v2", s]) for s in SOURCES.values()],
    ),
    tags={"dagster/max_retries": "0"},
    executor_def=dg.multiprocess_executor.configured({"max_concurrent": 1}),
)
