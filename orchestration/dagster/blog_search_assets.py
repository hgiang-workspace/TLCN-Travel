"""Blog retrieval assets share their implementation across jobs and Materialize."""

import os

import dagster as dg

from orchestration.dagster.blog_assets import BRONZE_KEY, ROOT, SILVER_KEYS
from orchestration.dagster.blog_ner_assets import NER_KEYS
from orchestration.dagster.googlemap_assets import (
    BRONZE,
    CONFIG,
    SILVER,
    materialize,
    spark_command,
)
from orchestration.dagster.vexere_assets import GEOGRAPHY_KEYS, run_cutoff

MAPPING = dg.AssetKey(["iceberg", "gold_v2", "blog_chunk_attractions"])
INDEX = dg.AssetKey(["qdrant", "travel_blog_chunks_v1"])
INPUTS = [*SILVER_KEYS.values(), *NER_KEYS.values(), SILVER]


@dg.asset(key=MAPPING, deps=INPUTS, group_name="blog_search", config_schema=CONFIG)
def blog_mapping(context: dg.AssetExecutionContext):
    cutoff = run_cutoff(context)
    return materialize(
        context, spark_command("scripts/gold/build_blog_search.py", cutoff), cutoff
    )


@dg.asset(
    key=INDEX,
    deps=[*INPUTS, MAPPING, *GEOGRAPHY_KEYS],
    group_name="blog_search",
    config_schema=CONFIG,
)
def blog_index(context: dg.AssetExecutionContext):
    return materialize(
        context,
        [
            os.environ["PYSPARK_PYTHON"],
            str(ROOT / "scripts/qdrant/blog_search.py"),
            "index",
        ],
        run_cutoff(context),
    )


build_blog_search = dg.define_asset_job(
    "build_blog_search",
    selection=dg.AssetSelection.assets(MAPPING, INDEX),
    executor_def=dg.in_process_executor,
)
blog_search_full_pipeline = dg.define_asset_job(
    "blog_search_full_pipeline",
    selection=dg.AssetSelection.assets(BRONZE_KEY, BRONZE, *INPUTS, MAPPING, INDEX),
    executor_def=dg.in_process_executor,
)
