"""Import one complete Maps export and its original blog aliases."""

import json
from pathlib import Path

import dagster as dg

from orchestration.dagster.blog_assets import ROOT
from orchestration.dagster.jobs import _run_gold_plan, run_bronze_import
from orchestration.dagster.vexere_assets import GEOGRAPHY_KEYS, run_cutoff
from travel_intelligence.ingestion.bronze_selection import (
    materializations_before,
    metadata_value,
)
from travel_intelligence.ingestion.googlemap import KIND, SOURCE, adapt_googlemap

BRONZE = dg.AssetKey(["bronze", SOURCE, KIND])
SILVER = dg.AssetKey(["iceberg", "silver_v2", "googlemap_attractions"])
CONFIG = {"as_of": dg.Field(str, default_value="")}


@dg.asset(key=BRONZE, group_name="googlemap_pipeline", config_schema=CONFIG)
def maps_bronze(context: dg.AssetExecutionContext):
    cutoff = run_cutoff(context)
    root = Path("/opt/dagster/inputs")
    path = root / "googlemap/attractions.jsonl"
    mapping = root.parent / "blog_entities_enrichment.csv"
    batch = adapt_googlemap(path, mapping, cutoff)

    def check():
        if adapt_googlemap(path, mapping, cutoff).batch_id != batch.batch_id:
            raise ValueError("Google Maps inputs changed before publication")

    result = run_bronze_import(
        context,
        dict(
            source=SOURCE,
            snapshot=str(path.relative_to(root)),
            ingest_date=cutoff.date().isoformat(),
            execute_writes=True,
        ),
        prepared_batches=(batch,),
        before_publish=check,
    )
    return dg.MaterializeResult(
        data_version=dg.DataVersion(batch.batch_id),
        metadata={
            "manifest_key": result["manifest_key"],
            "dagster/row_count": batch.accepted_records,
            "observations": batch.accepted_records - 1,
            "rows_updated": result["rows_updated"],
            "status": result["operation"],
            "input_pins": dg.MetadataValue.json(result["object_pins"]),
            "as_of": cutoff.isoformat(),
        },
    )


def materialize(context, command, cutoff, *, timeout=3600):
    completed = _run_gold_plan(context, command, timeout)
    if completed.returncode or not completed.stdout.strip():
        raise dg.Failure(f"{context.asset_key} failed. Inspect driver logs.")
    report = json.loads(completed.stdout.strip().splitlines()[-1])
    if report["status"] == "skipped":
        context.log.info("Thành công, không có dữ liệu mới được cập nhật")
    return dg.MaterializeResult(
        data_version=dg.DataVersion(report["input_version"]),
        metadata={
            "dagster/row_count": report["rows"],
            "as_of": cutoff.isoformat(),
            **{
                k: dg.MetadataValue.json(v) if isinstance(v, dict) else v
                for k, v in report.items()
            },
        },
    )


def spark_command(script, cutoff):
    return [
        "spark-submit",
        "--driver-memory",
        "768m",
        str(ROOT / script),
        "--as-of",
        cutoff.isoformat(),
        "--execute-writes",
    ]


@dg.asset(
    key=SILVER,
    deps=[BRONZE, *GEOGRAPHY_KEYS],
    group_name="googlemap_pipeline",
    config_schema=CONFIG,
)
def maps_silver(context: dg.AssetExecutionContext):
    cutoff = run_cutoff(context)
    record = next(
        materializations_before(
            BRONZE.path,
            cutoff,
            instance=context.instance,
            current_run_id=context.run_id,
        ),
        None,
    )
    if record is None:
        raise dg.Failure("Materialize Google Maps Bronze first")
    metadata = record.asset_materialization.metadata
    pins = metadata_value(metadata["input_pins"])
    command = spark_command("scripts/silver/load_googlemap.py", cutoff)
    return materialize(context, [*command, "--pins", json.dumps(pins)], cutoff)


googlemap_raw_to_silver = dg.define_asset_job(
    "googlemap_raw_to_silver",
    selection=dg.AssetSelection.assets(BRONZE, SILVER),
    executor_def=dg.in_process_executor,
)


REVIEWS = dg.AssetKey(["iceberg", "silver_v2", "googlemap_reviews"])
ASPECTS = dg.AssetKey(["iceberg", "silver_v2", "googlemap_review_aspects"])


def load_sentiment_table(context):
    cutoff = run_cutoff(context)
    command = spark_command("scripts/silver/load_googlemap.py", cutoff)
    return materialize(
        context, [*command, "--sentiment-table", context.asset_key.path[-1]], cutoff
    )


@dg.asset(
    key=REVIEWS, deps=[SILVER], group_name="googlemap_pipeline", config_schema=CONFIG
)
def googlemap_reviews(context: dg.AssetExecutionContext):
    return load_sentiment_table(context)


@dg.asset(
    key=ASPECTS,
    deps=[SILVER, REVIEWS],
    group_name="googlemap_pipeline",
    config_schema=CONFIG,
)
def googlemap_review_aspects(context: dg.AssetExecutionContext):
    return load_sentiment_table(context)


load_googlemap_sentiment = dg.define_asset_job(
    "load_googlemap_sentiment",
    selection=dg.AssetSelection.assets(REVIEWS, ASPECTS),
    executor_def=dg.in_process_executor,
)
