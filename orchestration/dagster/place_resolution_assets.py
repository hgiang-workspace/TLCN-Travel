"""Entity resolution consumes materialized Silver inputs; no ingestion rerun."""

import json
from pathlib import Path

import dagster as dg

from orchestration.dagster.jobs import _run_gold_plan

ROOT = Path(__file__).resolve().parents[2]
MATCH_KEYS = {
    table: dg.AssetKey(["iceberg", "silver_v2", table])
    for table in ("place_match_candidate", "place", "place_source_mapping")
}
INPUT_KEYS = [
    dg.AssetKey(["iceberg", "silver_v2", table])
    for table in ("tripadvisor_place", "foody_places", "osm_place", "booking_place")
]
INPUT_KEYS.append(dg.AssetKey(["iceberg", "gold_v2", "osm_place_destination"]))
CONFIG = {"decisions_csv": dg.Field(str, default_value="")}


def execute(context, stage):
    command = [
        "spark-submit",
        "--driver-memory",
        "1536m",
        str(ROOT / "scripts/silver/resolve_places.py"),
        "--stage",
        stage,
        "--execute-writes",
    ]
    if context.op_config["decisions_csv"]:
        command.extend(["--decisions", context.op_config["decisions_csv"]])
    completed = _run_gold_plan(context, command, 7200)
    if completed.returncode or not completed.stdout.strip():
        raise dg.Failure(
            "Place resolution failed; inspect Spark logs before retrying"
        )
    report = json.loads(completed.stdout.strip().splitlines()[-1])
    if all(w["status"] == "skipped" for w in report["writes"].values()):
        context.log.info("Thành công, không có dữ liệu mới được cập nhật")
    return report


def metadata(report, table):
    return {
        "dagster/row_count": report["writes"][table]["rows"],
        **report["writes"][table],
        "input_snapshots": dg.MetadataValue.json(report["input_snapshots"]),
        "candidate_status": dg.MetadataValue.json(report["candidate_status"]),
    }


@dg.asset(
    key=MATCH_KEYS["place_match_candidate"],
    deps=INPUT_KEYS,
    group_name="place_resolution",
    config_schema=CONFIG,
)
def place_match_candidate(context: dg.AssetExecutionContext):
    report = execute(context, "candidates")
    return dg.MaterializeResult(metadata=metadata(report, "place_match_candidate"))


@dg.multi_asset(
    specs=[
        dg.AssetSpec(
            MATCH_KEYS[table],
            deps=[*INPUT_KEYS, MATCH_KEYS["place_match_candidate"]],
            group_name="place_resolution",
        )
        for table in ("place", "place_source_mapping")
    ],
    config_schema=CONFIG,
    can_subset=False,
)
def resolved_places(context: dg.AssetExecutionContext):
    report = execute(context, "resolve")
    for table in ("place", "place_source_mapping"):
        yield dg.MaterializeResult(
            asset_key=MATCH_KEYS[table], metadata=metadata(report, table)
        )


RESOLUTION_ASSETS = [place_match_candidate, resolved_places]
find_place_matches = dg.define_asset_job(
    "find_place_matches",
    selection=dg.AssetSelection.assets(MATCH_KEYS["place_match_candidate"]),
    executor_def=dg.in_process_executor,
)
build_resolved_places = dg.define_asset_job(
    "build_resolved_places",
    selection=dg.AssetSelection.assets(
        MATCH_KEYS["place"], MATCH_KEYS["place_source_mapping"]
    ),
    executor_def=dg.in_process_executor,
)
place_resolution_pipeline = dg.define_asset_job(
    "place_resolution_pipeline",
    selection=dg.AssetSelection.assets(*MATCH_KEYS.values()),
    executor_def=dg.in_process_executor,
)
