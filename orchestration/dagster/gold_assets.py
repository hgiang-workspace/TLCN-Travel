"""Build dashboard Gold from verified Silver snapshots."""

import json
import re
import shutil
from pathlib import Path
from time import time

import dagster as dg

from orchestration.dagster.jobs import _run_gold_plan
from orchestration.dagster.silver_assets import ASSET_KEYS
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.gold.tiktok_video import BRIDGE_TABLE, FACT_TABLE

TIKTOK_VIDEO = "tiktok_video_reviewed"
TIKTOK_COMMENT = "tiktok_comment_reviewed"
TIKTOK_VIDEO_TABLES = tuple(table.rsplit(".", 1)[1] for table in (FACT_TABLE, BRIDGE_TABLE))
TIKTOK_TERMS_TABLE = "fact_tiktok_group_comment_term"
TIKTOK_TABLES = (*TIKTOK_VIDEO_TABLES, TIKTOK_TERMS_TABLE)

GOLD_SOURCES = {
    "fact_search_interest_monthly": ("google_trends_monthly", "build_google_trends_gold.py"),
    "fact_tourism_event": ("tourism_event", "build_tourism_events_gold.py"),
    "fact_weather_monthly": ("weather_daily", "build_weather_gold.py"),
    "fact_foody_map_place": ("foody_place_observation", "build_foody_map_gold.py"),
    "fact_transport_offer": ("vexere_offer_reviewed", "build_vexere_gold.py"),
    **{
        table: (TIKTOK_VIDEO, "build_reviewed_tiktok_gold.py")
        for table in TIKTOK_VIDEO_TABLES
    },
    TIKTOK_TERMS_TABLE: (
        (TIKTOK_VIDEO, TIKTOK_COMMENT), "build_tiktok_group_comment_terms_gold.py",
    ),
}

SINGLE_SOURCE_CONFIG = {
    "silver_snapshot_id": dg.Field(str, default_value=""),
    "silver_build_id": dg.Field(str, default_value=""),
}


def silver_input(context, database, source, *, snapshot_key="silver_snapshot_id", cutoff=None):
    snapshot = context.op_config[snapshot_key]
    build = context.op_config["silver_build_id"]
    if bool(snapshot) != bool(build):
        raise dg.Failure(f"Supply {snapshot_key} and silver_build_id together")
    table = f"travel.silver_v2.{source}"

    if not snapshot:
        if cutoff is not None:
            records = context.instance.fetch_materializations(
                dg.AssetRecordsFilter(asset_key=ASSET_KEYS[source], before_timestamp=cutoff),
                limit=1,
            ).records
            if not records:
                raise dg.Failure(f"Materialize Silver {source} or supply explicit snapshot/build")
            materialization = records[0].asset_materialization
        else:
            event = context.instance.get_latest_materialization_event(ASSET_KEYS[source])
            materialization = (
                event.dagster_event.event_specific_data.materialization if event else None
            )
        if materialization is not None:
            metadata = materialization.metadata
            snapshot = str(metadata["snapshot_id"].value)
            build = metadata["silver_build_id"].value
        else:
            refs = database.fetch_all(
                f"""SELECT snapshot_id FROM travel.silver_v2."{source}$refs"
                    WHERE name = 'main'""",
            )
            if len(refs) != 1 or refs[0]["snapshot_id"] is None:
                raise dg.Failure(f"No main Silver snapshot for {table}")
            snapshot = str(refs[0]["snapshot_id"])
            builds = database.fetch_all(
                f"SELECT DISTINCT silver_build_id FROM {table} FOR VERSION AS OF ? LIMIT 2",
                (int(snapshot),),
            )
            if len(builds) != 1 or not builds[0]["silver_build_id"]:
                raise dg.Failure(f"Supply an explicit Silver snapshot/build for {table}")
            build = builds[0]["silver_build_id"]

    if (
        re.fullmatch(r"[0-9]{1,19}", snapshot) is None
        or not 0 < int(snapshot) <= 2**63 - 1
        or re.fullmatch(r"sha256:[0-9a-f]{64}", build) is None
    ):
        raise dg.Failure(f"Invalid Silver snapshot/build for {table}")
    rows = database.fetch_all(
        f"""SELECT 1 AS present FROM {table} FOR VERSION AS OF ?
            WHERE silver_build_id = ? LIMIT 1""",
        (int(snapshot), build),
    )
    if not rows:
        raise dg.Failure(f"Silver snapshot {snapshot} does not contain build {build}")
    return snapshot, build


def _run_start(context):
    stats = context.instance.get_run_stats(context.run_id)
    return stats.start_time if stats.start_time is not None else time()


def _run_builder(context, loader, args, *, spark_options=()):
    submit = shutil.which("spark-submit")
    script = Path(__file__).resolve().parents[2] / "scripts" / "gold" / loader
    if not submit or not script.is_file():
        raise dg.Failure(f"Spark runtime or Gold builder missing for {loader}")
    result = _run_gold_plan(context, [
        submit, *spark_options, str(script), "--execute-writes", *args,
    ], 3600)
    if result.returncode:
        raise dg.Failure(f"Gold {loader} failed. See Spark validation in the run log.")
    lines = result.stdout.strip().splitlines()
    if not lines:
        raise dg.Failure(f"Missing Spark completion report for {loader}")
    return json.loads(lines[-1])


def _gold_key(table):
    return dg.AssetKey(["iceberg", "gold_v2", table])


def _gold_materialization(database, table, report, write, pins):
    target = f"travel.gold_v2.{table}"
    count = report["row_counts"][target]
    gold_build = report["gold_build_id"]
    gold_snapshot = write["snapshot_id"]
    status = write["status"]
    if (
        any(str(report["build_inputs"].get(key)) != value for key, value in pins.items())
        or status not in {"written", "already_present"}
        or not write["spark_snapshot_verified"]
    ):
        raise dg.Failure(f"Unverified Spark commit for {target}")
    rows = database.fetch_all(
        f"""SELECT count(*) AS n FROM {target} FOR VERSION AS OF ?
            WHERE gold_build_id = ?""",
        (int(gold_snapshot), gold_build),
    )
    if len(rows) != 1 or rows[0]["n"] != count:
        raise dg.Failure(f"Trino row count differs for {target}")
    return dg.MaterializeResult(
        asset_key=_gold_key(table),
        data_version=dg.DataVersion(gold_build),
        metadata={
            "dagster/row_count": count,
            "rows_updated": count if status == "written" else 0,
            "status": status,
            "gold_build_id": gold_build,
            "snapshot_id": gold_snapshot,
            "trino_verified": True,
            **pins,
        },
    )


def gold_asset(table, source, loader):
    target = f"travel.gold_v2.{table}"

    @dg.asset(
        key=_gold_key(table),
        deps=[ASSET_KEYS[source]],
        group_name="gold_v2",
        metadata={"table_name": target},
        config_schema=SINGLE_SOURCE_CONFIG,
    )
    def materialize_gold(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        database = TrinoDatabase(ApiSettings.from_env())
        silver_snapshot, silver_build = silver_input(context, database, source)
        report = _run_builder(context, loader, [
            "--silver-snapshot-id", silver_snapshot, "--silver-build-id", silver_build,
        ])
        if report["target"] != target:
            raise dg.Failure(f"Unexpected Gold target for {table}")
        write = report["write_result"]
        materialization = _gold_materialization(database, table, report, write, {
            "silver_build_id": silver_build, "silver_snapshot_id": silver_snapshot,
        })
        if write["status"] == "already_present":
            context.log.info("Thành công, không có dữ liệu mới được cập nhật")
        return materialization

    return materialize_gold


@dg.multi_asset(
    specs=[
        dg.AssetSpec(
            _gold_key(table), deps=[ASSET_KEYS[TIKTOK_VIDEO]], group_name="gold_v2",
            metadata={"table_name": f"travel.gold_v2.{table}"},
        )
        for table in TIKTOK_VIDEO_TABLES
    ],
    config_schema=SINGLE_SOURCE_CONFIG,
)
def tiktok_video_gold(context: dg.AssetExecutionContext):
    database = TrinoDatabase(ApiSettings.from_env())
    snapshot, build = silver_input(context, database, TIKTOK_VIDEO, cutoff=_run_start(context))
    report = _run_builder(context, GOLD_SOURCES[TIKTOK_VIDEO_TABLES[0]][1], [
        "--silver-snapshot-id", snapshot, "--silver-build-id", build,
    ])
    writes = report["write_results"]
    if set(writes) != {FACT_TABLE, BRIDGE_TABLE}:
        raise dg.Failure("Missing verified TikTok fact or bridge")
    pins = {"silver_snapshot_id": snapshot, "silver_build_id": build}
    results = [
        _gold_materialization(database, table, report, writes[f"travel.gold_v2.{table}"], pins)
        for table in TIKTOK_VIDEO_TABLES
    ]
    if all(write["status"] == "already_present" for write in writes.values()):
        context.log.info("Thành công, không có dữ liệu mới được cập nhật")
    yield from results


@dg.asset(
    key=_gold_key(TIKTOK_TERMS_TABLE),
    deps=[ASSET_KEYS[TIKTOK_VIDEO], ASSET_KEYS[TIKTOK_COMMENT]],
    group_name="gold_v2",
    metadata={"table_name": f"travel.gold_v2.{TIKTOK_TERMS_TABLE}"},
    config_schema={
        "video_snapshot_id": dg.Field(str, default_value=""),
        "comment_snapshot_id": dg.Field(str, default_value=""),
        "silver_build_id": dg.Field(str, default_value=""),
    },
)
def tiktok_comment_terms_gold(context: dg.AssetExecutionContext):
    database = TrinoDatabase(ApiSettings.from_env())
    cutoff = _run_start(context)
    video_snapshot, video_build = silver_input(
        context, database, TIKTOK_VIDEO, snapshot_key="video_snapshot_id", cutoff=cutoff,
    )
    comment_snapshot, comment_build = silver_input(
        context, database, TIKTOK_COMMENT, snapshot_key="comment_snapshot_id", cutoff=cutoff,
    )
    if video_build != comment_build:
        raise dg.Failure("TikTok Silver video and comment snapshots must share one build")
    report = _run_builder(context, GOLD_SOURCES[TIKTOK_TERMS_TABLE][1], [
        "--video-snapshot-id", video_snapshot, "--comment-snapshot-id", comment_snapshot,
        "--silver-build-id", video_build,
    ], spark_options=("--conf", "spark.pyspark.driver.python=/usr/local/bin/python3.11"))
    if report["target"] != f"travel.gold_v2.{TIKTOK_TERMS_TABLE}":
        raise dg.Failure("Unexpected Gold target for TikTok comment terms")
    write = report["write_result"]
    materialization = _gold_materialization(database, TIKTOK_TERMS_TABLE, report, write, {
        "video_snapshot_id": video_snapshot,
        "comment_snapshot_id": comment_snapshot,
        "silver_build_id": video_build,
    })
    if write["status"] == "already_present":
        context.log.info("Thành công, không có dữ liệu mới được cập nhật")
    return materialization


DASHBOARD_GOLD_ASSETS = [
    gold_asset(table, source, loader)
    for table, (source, loader) in GOLD_SOURCES.items()
    if table not in TIKTOK_TABLES
] + [tiktok_video_gold, tiktok_comment_terms_gold]

build_dashboard_gold = dg.define_asset_job(
    "build_dashboard_gold",
    selection=DASHBOARD_GOLD_ASSETS,
    executor_def=dg.in_process_executor,
)


def reference_asset(table, loader="load_region_province.py"):
    parents = {"province": "region", "destination": "province"}
    metadata = {"table_name": f"travel.gold_v2.{table}"}
    if table == "destination":
        metadata.update({
            "merge_key": "destination_id",
            "foreign_key": "province_id -> travel.gold_v2.province.province_id",
            "reference_scope": "province_id exists; no province version selected",
        })

    @dg.asset(
        key=_gold_key(table),
        deps=[_gold_key(parents[table])] if table in parents else [],
        group_name="gold_v2",
        metadata=metadata,
    )
    def load_reference(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        report = _run_builder(context, loader, ["--table", table])
        if (
            report["target"] != f"travel.gold_v2.{table}"
            or report["status"] not in {"written", "already_present"}
            or not report["spark_snapshot_verified"]
        ):
            raise dg.Failure(f"Unverified reference commit for {table}")
        if report["status"] == "already_present":
            context.log.info("Thành công, không có dữ liệu mới được cập nhật")
        return dg.MaterializeResult(
            data_version=dg.DataVersion(report["data_version"]),
            metadata={
                "dagster/row_count": report["row_count"],
                "rows_updated": report["rows_updated"],
                "status": report["status"],
                "snapshot_id": report["snapshot_id"],
                "source_csv": report["source_csv"],
                "source_sha256": report["source_sha256"],
                "build_inputs": dg.MetadataValue.json(report["build_inputs"]),
                "spark_snapshot_verified": True,
            },
        )

    return load_reference


REGION_PROVINCE_ASSETS = [reference_asset(table) for table in ("region", "province")]
DESTINATION_ASSET = reference_asset("destination", "load_destination.py")
