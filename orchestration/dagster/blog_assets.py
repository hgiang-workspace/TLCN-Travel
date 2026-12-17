"""Independent raw → Bronze → clean article chunks and destination relations."""

import hashlib
import json
from dataclasses import asdict
from pathlib import Path

import dagster as dg

from orchestration.dagster.jobs import _run_gold_plan, run_bronze_import
from orchestration.dagster.vexere_assets import GEOGRAPHY_KEYS, read_catalog, run_cutoff
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.ingestion.blog import (
    adapt_blog,
    canonical_json,
    snapshot_inventory,
)
from travel_intelligence.ingestion.bronze_selection import select_bronze
from travel_intelligence.silver.blog import CHUNK_OVERLAP, CHUNK_SIZE, TABLES
from travel_intelligence.silver.places import geography

ROOT = Path(__file__).resolve().parents[2]
BRONZE_KEY = dg.AssetKey(["bronze", "blog", "article_observation"])
SILVER_KEYS = {name: dg.AssetKey(["iceberg", "silver_v2", name]) for name in TABLES}


@dg.asset(
    key=BRONZE_KEY,
    deps=GEOGRAPHY_KEYS,
    group_name="blog_pipeline",
    config_schema={
        "snapshot": dg.Field(str, default_value="blog"),
        "as_of": dg.Field(str, default_value=""),
    },
)
def blog_bronze(context: dg.AssetExecutionContext):
    cutoff = run_cutoff(context)
    root = Path("/opt/dagster/inputs").resolve()
    relative = context.op_config["snapshot"]
    path = (root / relative).resolve()
    if not path.is_relative_to(root) or not path.is_dir():
        raise dg.Failure("Blog snapshot must be a directory inside /opt/dagster/inputs")
    inventory = snapshot_inventory(path)
    batch = adapt_blog(path, ingested_at=cutoff)
    if (
        hashlib.sha256(canonical_json(inventory).encode()).hexdigest()
        != batch.input_sha256
    ):
        raise dg.Failure("Blog inventory changed during adaptation; retry")
    if batch.rejected_records or not batch.accepted_records:
        detail = asdict(batch.errors[0]) if batch.errors else {}
        raise dg.Failure(
            "Blog raw validation failed",
            metadata={"first_error": dg.MetadataValue.json(detail)},
        )
    database = TrinoDatabase(ApiSettings.from_env())
    pins, catalog = read_catalog(database)
    provinces = {row["province_id"] for row in catalog["province"]}
    destinations = {
        row["destination_id"]: row["province_id"] for row in catalog["destination"]
    }
    for row in batch.rows:
        geography(json.loads(row.payload_json), provinces, destinations)

    def validate_inputs():
        digest = hashlib.sha256(
            canonical_json(snapshot_inventory(path)).encode()
        ).hexdigest()
        if digest != batch.input_sha256:
            raise ValueError("Blog raw directory changed before publication")
        if read_catalog(database)[0] != pins:
            raise ValueError("Blog geography changed before publication")

    report = run_bronze_import(
        context,
        {
            "source": "blog",
            "snapshot": relative,
            "ingest_date": cutoff.date().isoformat(),
            "execute_writes": True,
        },
        prepared_batches=(batch,),
        before_publish=validate_inputs,
    )
    issues = [asdict(issue) for issue in batch.warnings]
    for issue in issues:
        context.log.warning("%s: %s", issue["code"], issue["message"])
    errors_file = path / "errors.jsonl"
    crawl_errors = []
    if errors_file.is_file():
        for line in errors_file.read_text(encoding="utf-8-sig").splitlines():
            if line.strip():
                try:
                    crawl_errors.append(json.loads(line))
                except ValueError:
                    crawl_errors.append({"error": "invalid crawler error JSONL line"})
    if crawl_errors:
        context.log.warning(
            "Raw crawler reports %d errors; no replacement records created",
            len(crawl_errors),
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
            "warnings": dg.MetadataValue.json(issues),
            "crawler_errors": dg.MetadataValue.json(crawl_errors),
            "source_inventory": dg.MetadataValue.json(inventory),
            "as_of": cutoff.isoformat(),
        },
    )


def silver_asset(name):
    deps = [BRONZE_KEY, *GEOGRAPHY_KEYS]
    if name == "blog_article_destinations":
        deps.append(SILVER_KEYS["blog_articles_chunk"])

    @dg.asset(
        key=SILVER_KEYS[name],
        deps=deps,
        group_name="blog_pipeline",
        config_schema={
            "manifest_key": dg.Field(str, default_value=""),
            "bronze_run_id": dg.Field(str, default_value=""),
            "as_of": dg.Field(str, default_value=""),
            "chunk_size": dg.Field(int, default_value=CHUNK_SIZE),
            "chunk_overlap": dg.Field(int, default_value=CHUNK_OVERLAP),
        },
        metadata={"table_name": f"travel.silver_v2.{name}"},
    )
    def materialize(context: dg.AssetExecutionContext):
        cutoff = run_cutoff(context)
        config = context.op_config
        selected = select_bronze(
            "blog",
            cutoff,
            manifest_keys=[config["manifest_key"]] if config["manifest_key"] else (),
            bronze_run_id=config["bronze_run_id"] or None,
            instance=context.instance,
            current_run_id=context.run_id,
        )
        completed = _run_gold_plan(
            context,
            [
                "spark-submit",
                "--driver-memory",
                "768m",
                str(ROOT / "scripts/silver/load_blog.py"),
                "--table",
                name,
                "--manifest-key",
                selected.keys[0],
                "--as-of",
                cutoff.isoformat(),
                "--chunk-size",
                str(config["chunk_size"]),
                "--chunk-overlap",
                str(config["chunk_overlap"]),
                "--execute-writes",
            ],
            3600,
        )
        if completed.returncode or not completed.stdout.strip():
            raise dg.Failure("Blog Silver failed; inspect Spark logs before retry")
        report = json.loads(completed.stdout.strip().splitlines()[-1])
        write = report["writes"][name]
        if write["status"] == "skipped":
            context.log.info("Thành công, không có dữ liệu mới được cập nhật")
        return dg.MaterializeResult(
            data_version=dg.DataVersion(write["input_version"]),
            metadata={
                **{key: value for key, value in write.items() if key != "input_pins"},
                "input_pins": dg.MetadataValue.json(write["input_pins"]),
                "dagster/row_count": write["rows"],
                "manifest_key": selected.keys[0],
                "bronze_run_id": selected.run_id,
                "quality": dg.MetadataValue.json(report["quality"]),
                "as_of": report["as_of"],
            },
        )

    return materialize


BLOG_ASSETS = [blog_bronze, *(silver_asset(name) for name in TABLES)]
import_blog_bronze = dg.define_asset_job(
    "import_blog_bronze",
    selection=dg.AssetSelection.assets(BRONZE_KEY),
    executor_def=dg.in_process_executor,
)
load_blog_silver = dg.define_asset_job(
    "load_blog_silver",
    selection=dg.AssetSelection.assets(*SILVER_KEYS.values()),
    executor_def=dg.in_process_executor,
)
blog_raw_to_silver = dg.define_asset_job(
    "blog_raw_to_silver",
    selection=dg.AssetSelection.assets(BRONZE_KEY, *SILVER_KEYS.values()),
    executor_def=dg.in_process_executor,
)
