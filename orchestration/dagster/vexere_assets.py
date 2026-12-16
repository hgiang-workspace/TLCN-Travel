"""Materialize Vexere geography Bronze and the current Silver observation snapshot."""

import hashlib
import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg

from orchestration.dagster.jobs import _run_gold_plan, run_bronze_import
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.ingestion.bronze_selection import select_bronze
from travel_intelligence.ingestion.vexere_geography import (
    adapt_vexere_geography,
    load_geography,
)

ROOT = Path(__file__).resolve().parents[2]
BRONZE_KEY = dg.AssetKey(["bronze", "vexere", "transport_offer"])
SILVER_KEY = dg.AssetKey(["iceberg", "silver_v2", "vexere_transport"])
GEOGRAPHY_KEYS = [
    dg.AssetKey(["iceberg", "gold_v2", t]) for t in ("province", "destination")
]


def run_cutoff(context):
    override = context.op_config.get("as_of", "")
    start = context.instance.get_run_stats(context.run_id).start_time
    result = (
        datetime.fromisoformat(override)
        if override
        else (
            datetime.fromtimestamp(start, ZoneInfo("Asia/Ho_Chi_Minh"))
            if start is not None
            else datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
        )
    )
    if result.utcoffset() is None:
        raise dg.Failure("as_of needs a timezone")
    return result.astimezone(ZoneInfo("Asia/Ho_Chi_Minh"))


def read_catalog(database):
    pins, rows = {}, {}
    for name, columns in (
        ("province", "province_id, name"),
        ("destination", "destination_id, name, destination_type, province_id"),
    ):
        refs = database.fetch_all(
            f"SELECT snapshot_id FROM travel.gold_v2.\"{name}$refs\" WHERE name='main'"
        )
        if len(refs) != 1:
            raise ValueError(f"Missing geography snapshot for {name}")
        pins[name] = refs[0]["snapshot_id"]
        suffix = " WHERE valid_to IS NULL" if name == "province" else ""
        rows[name] = database.fetch_all(
            f"SELECT {columns} FROM travel.gold_v2.{name} FOR VERSION AS OF ?" + suffix,
            [pins[name]],
        )
    return pins, rows


@dg.asset(
    key=BRONZE_KEY,
    deps=GEOGRAPHY_KEYS,
    group_name="vexere_pipeline",
    config_schema={
        "snapshot": dg.Field(
            str,
            default_value="vexere/vexere_transport_depart_28-11-2026_20261127T071357022814Z.json",
        ),
        "geography_config": dg.Field(
            str, default_value="configs/geography/vexere_geography.yaml"
        ),
        "as_of": dg.Field(str, default_value=""),
    },
)
def vexere_bronze(context: dg.AssetExecutionContext):
    cutoff = run_cutoff(context)
    relative = context.op_config["snapshot"]
    input_root = Path("/opt/dagster/inputs").resolve()
    path = (input_root / relative).resolve()
    if not path.is_relative_to(input_root) or not path.is_file():
        raise dg.Failure("Vexere snapshot must be a file inside /opt/dagster/inputs")
    geo = load_geography(ROOT / context.op_config["geography_config"])
    database = TrinoDatabase(ApiSettings.from_env())
    pins, catalog = read_catalog(database)
    expected = {
        "province": list(geo.provinces.values()),
        "destination": list(geo.destinations.values()),
    }

    def signature(values):
        return {tuple(sorted(r.items())) for r in values}

    for name, records in catalog.items():
        if signature(records) != signature(expected[name]):
            raise dg.Failure(
                f"Vexere {name} CSV differs from the pinned Iceberg catalog"
            )
    batch = adapt_vexere_geography(path, ingested_at=cutoff, geography=geo)

    def validate_inputs():
        if hashlib.sha256(path.read_bytes()).hexdigest() != batch.input_sha256:
            raise ValueError("Vexere source changed before publication")
        if load_geography(geo.config).fingerprint != geo.fingerprint:
            raise ValueError("Vexere geography/config changed before publication")
        if read_catalog(database)[0] != pins:
            raise ValueError("Geography snapshots changed before publication")

    summary = run_bronze_import(
        context,
        {
            "source": "vexere_geography",
            "snapshot": relative,
            "ingest_date": cutoff.date().isoformat(),
            "execute_writes": True,
        },
        prepared_batches=(batch,),
        before_publish=validate_inputs,
    )
    counts = {}
    for endpoint in ("origin", "destination"):
        values = [
            json.loads(r.payload_json)["geography_mapping"][endpoint]["status"]
            for r in batch.rows
        ]
        counts[endpoint] = {value: values.count(value) for value in sorted(set(values))}
    return dg.MaterializeResult(
        data_version=dg.DataVersion(batch.batch_id),
        metadata={
            "manifest_key": summary["manifest_key"],
            "batch_id": batch.batch_id,
            "input_sha256": batch.input_sha256,
            "dagster/row_count": batch.accepted_records,
            "rows_updated": summary["rows_updated"],
            "status": summary["operation"],
            "input_pins": dg.MetadataValue.json(summary["object_pins"]),
            "geography_snapshots": dg.MetadataValue.json(pins),
            "geography_fingerprint": geo.fingerprint,
            "as_of": cutoff.isoformat(),
            "geography_counts": dg.MetadataValue.json(counts),
        },
    )


@dg.asset(
    key=SILVER_KEY,
    deps=[BRONZE_KEY, *GEOGRAPHY_KEYS],
    group_name="vexere_pipeline",
    config_schema={
        "manifest_key": dg.Field(str, default_value=""),
        "bronze_run_id": dg.Field(str, default_value=""),
        "stop_crosswalk": dg.Field(
            str, default_value="configs/geography/vexere_stop_crosswalk_v1.csv"
        ),
        "as_of": dg.Field(str, default_value=""),
    },
    metadata={"table_name": "travel.silver_v2.vexere_transport"},
)
def vexere_silver(context: dg.AssetExecutionContext):
    cutoff = run_cutoff(context)
    selected = select_bronze(
        "vexere",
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
        str(ROOT / "scripts/silver/load_vexere_transport.py"),
        "--manifest-key",
        key,
        "--as-of",
        cutoff.isoformat(),
        "--stop-crosswalk",
        str(ROOT / context.op_config["stop_crosswalk"]),
        "--execute-writes",
    ]
    completed = _run_gold_plan(context, command, 3600)
    if completed.returncode or not completed.stdout.strip():
        raise dg.Failure("Vexere Silver failed; inspect Spark logs before retrying")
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
            "input_version": report["input_version"],
            "as_of": report["as_of"],
            "input_pins": dg.MetadataValue.json(report["input_pins"]),
            "quality": dg.MetadataValue.json(report["quality"]),
        },
    )


VEXERE_ASSETS = [vexere_bronze, vexere_silver]
import_vexere_bronze = dg.define_asset_job(
    "import_vexere_bronze",
    selection=dg.AssetSelection.assets(BRONZE_KEY),
    executor_def=dg.in_process_executor,
)
load_vexere_transport = dg.define_asset_job(
    "load_vexere_transport",
    selection=dg.AssetSelection.assets(SILVER_KEY),
    executor_def=dg.in_process_executor,
)
vexere_raw_to_silver = dg.define_asset_job(
    "vexere_raw_to_silver",
    selection=dg.AssetSelection.assets(BRONZE_KEY, SILVER_KEY),
    executor_def=dg.in_process_executor,
)
