"""Load externally produced NER without rerunning the Blog ingestion job."""

import json
from pathlib import Path

import dagster as dg

from orchestration.dagster.blog_assets import ROOT, SILVER_KEYS
from orchestration.dagster.jobs import _run_gold_plan
from orchestration.dagster.mia_assets import SILVER_KEYS as MIA_KEYS
from orchestration.dagster.vexere_assets import run_cutoff
from travel_intelligence.silver.blog_ner import MENTIONS, REGISTRY

NER_KEYS = {
    name: dg.AssetKey(["iceberg", "silver_v2", name]) for name in (MENTIONS, REGISTRY)
}
INPUT = Path("/opt/dagster/ner")


def ner_asset(name):
    schema = {"as_of": dg.Field(str, default_value="")}
    parents = [NER_KEYS[MENTIONS]]
    if name == MENTIONS:
        parents = [SILVER_KEYS["blog_articles_chunk"], MIA_KEYS["mia_articles_chunk"]]
        schema["snapshot"] = dg.Field(str, default_value="")
        schema["mia_snapshot"] = dg.Field(
            str, default_value="annotated/mia_articles_ner_v4.jsonl"
        )

    @dg.asset(
        key=NER_KEYS[name],
        deps=parents,
        group_name="blog_ner",
        config_schema=schema,
        metadata={"table_name": f"travel.silver_v2.{name}"},
    )
    def materialize(context: dg.AssetExecutionContext):
        cutoff = run_cutoff(context)
        command = [
            "spark-submit",
            "--driver-memory",
            "768m",
            str(ROOT / "scripts/silver/load_blog_ner.py"),
            "--table",
            name,
            "--as-of",
            cutoff.isoformat(),
            "--execute-writes",
        ]
        if name == MENTIONS:
            selected = context.op_config["snapshot"]
            if not selected:
                selected = "output/blog_chunk_entities.jsonl"
                if not (INPUT / selected).exists():
                    selected = "annotated/blog_articles_chunk_all.jsonl"
            for flag, relative in (
                ("--input", selected),
                ("--mia-input", context.op_config["mia_snapshot"]),
            ):
                path = (INPUT / relative).resolve()
                context.log.info("NER input: %s", path)
                if (
                    not path.is_relative_to(INPUT)
                    or not path.is_file()
                    or path.suffix != ".jsonl"
                ):
                    raise dg.Failure(f"Missing or invalid NER JSONL: {path}")
                command.extend([flag, str(path)])
        completed = _run_gold_plan(context, command, 3600)
        if completed.returncode or not completed.stdout.strip():
            raise dg.Failure(
                f"{name} failed. Inspect Spark logs for input or commit errors."
            )
        report = json.loads(completed.stdout.strip().splitlines()[-1])
        if report["status"] == "skipped":
            context.log.info("Thành công, không có dữ liệu mới được cập nhật")
        return dg.MaterializeResult(
            data_version=dg.DataVersion(report["input_version"]),
            metadata={
                "dagster/row_count": report["rows"],
                "input_pins": dg.MetadataValue.json(report["input_pins"]),
                "snapshot_id": report["snapshot_id"],
                "rows_updated": report["rows_updated"],
                "status": report["status"],
                "as_of": cutoff.isoformat(),
            },
        )

    return materialize


NER_ASSETS = [ner_asset(name) for name in NER_KEYS]
load_blog_ner_silver = dg.define_asset_job(
    "load_blog_ner_silver",
    selection=dg.AssetSelection.assets(*NER_KEYS.values()),
    executor_def=dg.in_process_executor,
)
