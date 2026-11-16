"""One external asset per catalog table; one manual, read-only observation job."""

import dagster as dg

from orchestration.dagster.jobs import (
    build_dim_geography,
    build_tripadvisor_gold,
    import_bronze,
    index_qdrant,
    load_multisource_silver_v2,
    load_tripadvisor_silver_v2,
    plan_gold,
    plan_tripadvisor_gold,
    validate_bronze,
)
from orchestration.dagster.resources import ObservationResource


def iceberg_key(schema: str, table: str) -> dg.AssetKey:
    return dg.AssetKey(["iceberg", schema, table])


# Source-code-verified processing inputs, not inferred from similarly named tables.
# gold/tripadvisor_mvp.py:build_gold_frames; qdrant/silver_v2.py:read_inputs.
GOLD_INPUTS = {
    "dim_place": (("silver_v2", "source_place"),),
    "fact_place_overview": tuple(
        ("silver_v2", name)
        for name in (
            "source_place",
            "source_record",
            "place_rating_observation",
            "review",
            "review_sentiment",
        )
    ),
    "fact_place_aspect": (
        ("silver_v2", "review"),
        ("silver_v2", "review_aspect_sentiment"),
    ),
}


def table_assets(tables: tuple[tuple[str, str], ...]) -> list[dg.AssetSpec]:
    available = set(tables)
    if len(available) != len(tables):
        raise ValueError("duplicate physical tables")
    assets = [dg.AssetSpec("bronze_validation")]
    for schema, table in sorted(available):
        deps = (
            [dg.AssetKey("bronze_validation")]
            if schema == "silver_v2"
            else [
                iceberg_key(*parent)
                for parent in GOLD_INPUTS.get(table, ())
                if parent in available
            ]
        )
        metadata = {"catalog": "travel", "schema": schema, "table_name": table}
        if schema == "silver_v2" and table == "review":
            metadata["disabled_execution_units"] = dg.MetadataValue.json(
                {
                    "tripadvisor_native_enrichment": {
                        "status": "BLOCKED",
                        "reason": (
                            "Full-corpus runner/persistence not verified; "
                            "sample CLI excluded"
                        ),
                    },
                }
            )
        if schema == "silver_v2" and table == "review":
            metadata["native_normalization"] = (
                "Manual load_tripadvisor_silver_v2 registered; runtime NOT VERIFIED; "
                "existing-place incremental SCD2 and foreign-build key collisions fail closed"
            )
        assets.append(
            dg.AssetSpec(
                iceberg_key(schema, table),
                deps=deps,
                group_name=schema,
                metadata=metadata,
            )
        )
    assets.append(
        dg.AssetSpec(
            "qdrant_generation",
            deps=[
                iceberg_key("silver_v2", name)
                for name in ("review", "review_sentiment", "review_aspect_sentiment")
                if ("silver_v2", name) in available
            ],
        )
    )
    return assets


@dg.op(required_resource_keys={"observer"}, retry_policy=dg.RetryPolicy(max_retries=0))
def observe_states(context):
    observer = context.resources.observer
    # Rediscover on each manual run. Reload the existing code location after
    # catalog DDL to synchronize the declarative UI inventory; no registry/state.
    tables = observer.discover_tables()
    sources = [(dg.AssetKey("bronze_validation"), observer.bronze)]
    for schema, table in tables:
        sources.append(
            (
                iceberg_key(schema, table),
                lambda schema=schema, table=table: observer.iceberg_table(
                    schema, table
                ),
            )
        )
    sources.append((dg.AssetKey("qdrant_generation"), observer.qdrant))
    outcomes = {}
    for key, read in sources:
        try:
            observed = read()
        except Exception as exc:
            context.log_event(
                dg.AssetObservation(
                    key,
                    metadata={"outcome": "FAIL", "error_type": type(exc).__name__},
                )
            )
            raise dg.Failure(
                f"Read-only observation failed: {key.to_user_string()}; "
                f"{type(exc).__name__}"
            ) from None
        metadata = {
            "outcome": observed["outcome"],
            "observed_at_utc": observed.get("observed_at_utc", "See event timestamp"),
            "evidence": dg.MetadataValue.json(observed),
        }
        if observed.get("column_schema"):
            metadata["dagster/column_schema"] = dg.TableSchema(
                columns=[
                    dg.TableColumn(
                        name=c["column_name"],
                        type=c["data_type"],
                        constraints=dg.TableColumnConstraints(
                            nullable=c["is_nullable"] == "YES"
                        ),
                    )
                    for c in observed["column_schema"]
                ]
            )
        if observed.get("row_count") is not None:
            metadata["dagster/row_count"] = observed["row_count"]
        context.log_event(dg.AssetObservation(key, metadata=metadata))
        outcomes[key.to_user_string()] = observed["outcome"]
        context.log.info("%s: %s", key.to_user_string(), observed["outcome"])
    context.add_output_metadata({"outcomes": dg.MetadataValue.json(outcomes)})
    return outcomes


@dg.job(tags={"dagster/max_retries": "0", "scope": "m1-read-only"})
def observe_current_v2():
    observe_states()


@dg.definitions
def defs():
    # Native lazy loader: imports/tests need no live catalog. Catalog failures
    # are load errors, not an invented empty inventory or stale snapshot fallback.
    return dg.Definitions(
        assets=table_assets(ObservationResource().discover_tables()),
        jobs=[
            observe_current_v2,
            validate_bronze,
            plan_gold,
            plan_tripadvisor_gold,
            build_dim_geography,
            build_tripadvisor_gold,
            load_multisource_silver_v2,
            load_tripadvisor_silver_v2,
            index_qdrant,
            import_bronze,
        ],
        resources={"observer": ObservationResource()},
    )
