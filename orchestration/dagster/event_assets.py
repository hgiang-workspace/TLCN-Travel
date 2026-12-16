"""Raw event import and minimal Silver events, with defaults in Dagster config."""

import hashlib
import json
from dataclasses import asdict, replace
from pathlib import Path

import dagster as dg

from orchestration.dagster.jobs import _run_gold_plan, run_bronze_import
from orchestration.dagster.vexere_assets import GEOGRAPHY_KEYS, read_catalog, run_cutoff
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.ingestion.adapters import adapt_tourism_events
from travel_intelligence.ingestion.bronze_selection import select_bronze
from travel_intelligence.silver.events import normalize_events

ROOT = Path(__file__).resolve().parents[2]
BRONZE_KEY = dg.AssetKey(["bronze", "tourism_events", "event"])
SILVER_KEY = dg.AssetKey(["iceberg", "silver_v2", "tourism_events"])


@dg.asset(
    key=BRONZE_KEY,
    deps=GEOGRAPHY_KEYS,
    group_name="events_pipeline",
    config_schema={
        "snapshot": dg.Field(str, default_value="tourism_events.json"),
        "as_of": dg.Field(str, default_value=""),
    },
)
def events_bronze(context: dg.AssetExecutionContext):
    cutoff = run_cutoff(context)
    root = Path("/opt/dagster/inputs").resolve()
    relative = context.op_config["snapshot"]
    path = (root / relative).resolve()
    if not path.is_relative_to(root) or not path.is_file():
        raise dg.Failure("Event snapshot must be a file inside /opt/dagster/inputs")
    batch = adapt_tourism_events(path)
    if batch.rejected_records or not batch.accepted_records:
        raise dg.Failure("Event raw validation failed before publication")
    batch = replace(
        batch,
        rows=tuple(replace(row, ingested_at=cutoff.isoformat()) for row in batch.rows),
    )
    database = TrinoDatabase(ApiSettings.from_env())
    pins, catalog = read_catalog(database)
    normalize_events(
        [asdict(row) for row in batch.rows],
        {r["province_id"] for r in catalog["province"]},
        {r["destination_id"]: r["province_id"] for r in catalog["destination"]},
    )

    def validate_inputs():
        if hashlib.sha256(path.read_bytes()).hexdigest() != batch.input_sha256:
            raise ValueError("Event raw changed before publication")
        if read_catalog(database)[0] != pins:
            raise ValueError("Event geography changed before publication")

    report = run_bronze_import(
        context,
        {
            "source": "tourism_events",
            "snapshot": relative,
            "ingest_date": cutoff.date().isoformat(),
            "execute_writes": True,
        },
        prepared_batches=(batch,),
        before_publish=validate_inputs,
    )
    return dg.MaterializeResult(
        data_version=dg.DataVersion(batch.batch_id),
        metadata={
            "manifest_key": report["manifest_key"],
            "batch_id": batch.batch_id,
            "dagster/row_count": batch.accepted_records,
            "rows_updated": report["rows_updated"],
            "status": report["operation"],
            "input_pins": dg.MetadataValue.json(report["object_pins"]),
            "geography_snapshots": dg.MetadataValue.json(pins),
            "as_of": cutoff.isoformat(),
        },
    )


@dg.asset(
    key=SILVER_KEY,
    deps=[BRONZE_KEY, *GEOGRAPHY_KEYS],
    group_name="events_pipeline",
    config_schema={
        "manifest_key": dg.Field(str, default_value=""),
        "bronze_run_id": dg.Field(str, default_value=""),
        "as_of": dg.Field(str, default_value=""),
    },
    metadata={"table_name": "travel.silver_v2.tourism_events"},
)
def events_silver(context: dg.AssetExecutionContext):
    cutoff = run_cutoff(context)
    selected = select_bronze(
        "tourism_events",
        cutoff,
        manifest_keys=[context.op_config["manifest_key"]]
        if context.op_config["manifest_key"]
        else (),
        bronze_run_id=context.op_config["bronze_run_id"] or None,
        instance=context.instance,
        current_run_id=context.run_id,
    )
    (key,) = selected.keys
    command = [
        "spark-submit",
        "--driver-memory",
        "768m",
        str(ROOT / "scripts/silver/load_tourism_events.py"),
        "--manifest-key",
        key,
        "--as-of",
        cutoff.isoformat(),
        "--execute-writes",
    ]
    completed = _run_gold_plan(context, command, 3600)
    if completed.returncode or not completed.stdout.strip():
        raise dg.Failure("Event Silver failed; inspect Spark logs before retrying")
    report = json.loads(completed.stdout.strip().splitlines()[-1])
    write = report["write"]
    if write["status"] == "skipped":
        context.log.info("Thành công, không có dữ liệu mới được cập nhật")
    return dg.MaterializeResult(
        data_version=dg.DataVersion(report["input_version"]),
        metadata={
            **write,
            "dagster/row_count": write["rows"],
            "manifest_key": key,
            "bronze_run_id": selected.run_id,
            "input_version": report["input_version"],
            "input_pins": dg.MetadataValue.json(report["input_pins"]),
            "quality": dg.MetadataValue.json(report["quality"]),
            "as_of": report["as_of"],
        },
    )


EVENT_ASSETS = [events_bronze, events_silver]
import_events_bronze = dg.define_asset_job(
    "import_events_bronze",
    selection=dg.AssetSelection.assets(BRONZE_KEY),
    executor_def=dg.in_process_executor,
)
load_tourism_events = dg.define_asset_job(
    "load_tourism_events",
    selection=dg.AssetSelection.assets(SILVER_KEY),
    executor_def=dg.in_process_executor,
)
events_raw_to_silver = dg.define_asset_job(
    "events_raw_to_silver",
    selection=dg.AssetSelection.assets(BRONZE_KEY, SILVER_KEY),
    executor_def=dg.in_process_executor,
)
