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
from orchestration.dagster.mia_assets import BRONZE_KEY as MIA_BRONZE
from orchestration.dagster.mia_assets import SILVER_KEYS as MIA_KEYS
from orchestration.dagster.vexere_assets import GEOGRAPHY_KEYS, run_cutoff

MAPPING = dg.AssetKey(["iceberg", "gold_v2", "blog_chunk_attractions"])
ENTITY_MAPPING = dg.AssetKey(["iceberg", "gold_v2", "blog_entity_mapping"])
INDEX = dg.AssetKey(["qdrant", "travel_blog_chunks_v1"])
INPUTS = [
    *SILVER_KEYS.values(),
    *NER_KEYS.values(),
    SILVER,
    MIA_KEYS["mia_articles_chunk"],
]


@dg.asset(key=MAPPING, deps=INPUTS, group_name="blog_search", config_schema=CONFIG)
def blog_mapping(context: dg.AssetExecutionContext):
    cutoff = run_cutoff(context)
    return materialize(
        context, spark_command("scripts/gold/build_blog_search.py", cutoff), cutoff
    )


@dg.asset(
    key=ENTITY_MAPPING,
    deps=[*INPUTS, MAPPING],
    group_name="blog_search",
    config_schema=CONFIG,
)
def blog_entity_mapping(context: dg.AssetExecutionContext):
    cutoff = run_cutoff(context)
    return materialize(
        context,
        spark_command("scripts/gold/build_blog_entity_mapping.py", cutoff),
        cutoff,
    )


build_blog_entity_mapping = dg.define_asset_job(
    "build_blog_entity_mapping",
    selection=dg.AssetSelection.assets(ENTITY_MAPPING),
    executor_def=dg.in_process_executor,
)


@dg.asset(
    key=INDEX,
    deps=[*INPUTS, MIA_KEYS["mia_images"], MAPPING, ENTITY_MAPPING, *GEOGRAPHY_KEYS],
    group_name="blog_search",
    config_schema={**CONFIG, "timeout_seconds": dg.Field(int, default_value=86400)},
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
        timeout=context.op_config["timeout_seconds"],
    )


build_blog_search = dg.define_asset_job(
    "build_blog_search",
    selection=dg.AssetSelection.assets(MAPPING, ENTITY_MAPPING, INDEX),
    executor_def=dg.in_process_executor,
)
blog_search_full_pipeline = dg.define_asset_job(
    "blog_search_full_pipeline",
    selection=dg.AssetSelection.assets(
        BRONZE_KEY,
        BRONZE,
        MIA_BRONZE,
        MIA_KEYS["mia_images"],
        *INPUTS,
        MAPPING,
        ENTITY_MAPPING,
        INDEX,
    ),
    executor_def=dg.in_process_executor,
)
