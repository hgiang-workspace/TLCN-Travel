"""Dagster definitions for materializable assets and existing catalog tables."""

import dagster as dg

from orchestration.dagster.mia_assets import MIA_ASSETS, mia_raw_to_silver
from orchestration.dagster.mia_assets import SILVER_KEYS as MIA_KEYS
from orchestration.dagster.blog_assets import (
    BLOG_ASSETS,
    blog_raw_to_silver,
    import_blog_bronze,
    load_blog_silver,
)
from orchestration.dagster.blog_assets import (
    SILVER_KEYS as BLOG_KEYS,
)
from orchestration.dagster.blog_ner_assets import (
    NER_ASSETS,
    NER_KEYS,
    load_blog_ner_silver,
)
from orchestration.dagster.blog_search_assets import (
    ENTITY_MAPPING, blog_entity_mapping, build_blog_entity_mapping,
    MAPPING, blog_mapping, blog_index, build_blog_search, blog_search_full_pipeline,
)
from orchestration.dagster.googlemap_assets import (
    SILVER as MAPS_SILVER, maps_bronze, maps_silver, googlemap_raw_to_silver,
    googlemap_reviews, googlemap_review_aspects, load_googlemap_sentiment,
)
from orchestration.dagster.dashboard_current_assets import (
    CURRENT_ASSETS,
    build_dashboard_current,
    dashboard_current_pipeline,
)
from orchestration.dagster.dashboard_current_assets import (
    KEYS as CURRENT_KEYS,
)
from orchestration.dagster.event_assets import (
    EVENT_ASSETS,
    events_raw_to_silver,
    import_events_bronze,
    load_tourism_events,
)
from orchestration.dagster.event_assets import (
    SILVER_KEY as EVENTS_SILVER_KEY,
)
from orchestration.dagster.gold_assets import (
    DASHBOARD_GOLD_ASSETS,
    DESTINATION_ASSET,
    GOLD_SOURCES,
    REGION_PROVINCE_ASSETS,
    build_dashboard_gold,
)
from orchestration.dagster.google_trends_assets import (
    GOOGLE_TRENDS_ASSETS,
    collect_google_trends_daily,
    google_trends_daily_pipeline,
    load_google_trends_daily,
)
from orchestration.dagster.google_trends_assets import (
    SILVER_KEY as TRENDS_DAILY_KEY,
)
from orchestration.dagster.jobs import (
    bronze_ingestion,
    build_dim_geography,
    build_tripadvisor_gold,
    import_bronze,
    index_qdrant,
    load_destination,
    load_multisource_silver_v2,
    load_region_province,
    load_tripadvisor_silver_v2,
    plan_gold,
    plan_tripadvisor_gold,
)
from orchestration.dagster.osm_assets import (
    OSM_ASSETS,
    ingest_osm_bronze,
    load_osm_silver,
    osm_pipeline,
)
from orchestration.dagster.osm_geography_assets import (
    GEO_TABLES,
    GEOGRAPHY_ASSETS,
    load_osm_geographic_assignment,
    osm_geography_pipeline,
)
from orchestration.dagster.place_assets import (
    BOOKING_ASSETS,
    PLACE_ASSETS,
    PLACE_KEYS,
    TIKTOK_ASSETS,
    load_booking_places,
    load_foody_places,
    load_places,
    load_tiktok_silver,
    load_tripadvisor_places,
)
from orchestration.dagster.place_resolution_assets import (
    MATCH_KEYS,
    RESOLUTION_ASSETS,
    build_resolved_places,
    find_place_matches,
    place_resolution_pipeline,
)
from orchestration.dagster.resources import ObservationResource
from orchestration.dagster.silver_assets import (
    ASSET_KEYS,
    DASHBOARD_SILVER_ASSETS,
    load_dashboard_silver,
    load_vexere_silver,
)
from orchestration.dagster.vexere_assets import (
    SILVER_KEY as VEXERE_SILVER_KEY,
)
from orchestration.dagster.vexere_assets import (
    VEXERE_ASSETS,
    import_vexere_bronze,
    load_vexere_transport,
    vexere_raw_to_silver,
)
from orchestration.dagster.weather_history_assets import (
    SILVER_KEY as WEATHER_HISTORY_KEY,
)
from orchestration.dagster.weather_history_assets import (
    WEATHER_HISTORY_ASSETS,
    weather_history_pipeline,
)


def iceberg_key(schema: str, table: str) -> dg.AssetKey:
    if schema == "silver_v2" and table in ASSET_KEYS:
        return ASSET_KEYS[table]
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
    assets = []
    for schema, table in sorted(available):
        if dg.AssetKey(["iceberg", schema, table]) in (
            *MIA_KEYS.values(),
            *BLOG_KEYS.values(), *NER_KEYS.values(), MAPS_SILVER, MAPPING, ENTITY_MAPPING,
            googlemap_reviews.key, googlemap_review_aspects.key,
        ):
            continue
        if dg.AssetKey(["iceberg", schema, table]) in set(CURRENT_KEYS.values()):
            continue
        if dg.AssetKey(["iceberg", schema, table]) in {VEXERE_SILVER_KEY, EVENTS_SILVER_KEY, TRENDS_DAILY_KEY, WEATHER_HISTORY_KEY}:
            continue
        if schema == "silver_v2" and (table in PLACE_KEYS or table in MATCH_KEYS):
            continue
        if schema == "silver_v2" and table == "osm_place":
            continue
        if schema == "silver_v2" and table in ASSET_KEYS:
            continue
        if schema == "gold_v2" and table in {
            *GOLD_SOURCES, *GEO_TABLES, "region", "province", "destination",
        }:
            continue
        deps = (
            [dg.AssetKey("bronze_ingestion")]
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
    sources = []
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
        assets=[
            *BLOG_ASSETS,
            *MIA_ASSETS,
            *NER_ASSETS,
            maps_bronze, maps_silver, blog_mapping, blog_entity_mapping, blog_index,
            googlemap_reviews, googlemap_review_aspects,
            *CURRENT_ASSETS,
            *WEATHER_HISTORY_ASSETS,
            *GOOGLE_TRENDS_ASSETS,
            *EVENT_ASSETS,
            *VEXERE_ASSETS,
            *RESOLUTION_ASSETS,
            *PLACE_ASSETS,
            *TIKTOK_ASSETS,
            *BOOKING_ASSETS,
            *OSM_ASSETS,
            *GEOGRAPHY_ASSETS,
            bronze_ingestion, *DASHBOARD_SILVER_ASSETS,
            *DASHBOARD_GOLD_ASSETS,
            *REGION_PROVINCE_ASSETS,
            DESTINATION_ASSET,
            *table_assets(ObservationResource().discover_tables()),
        ],
        jobs=[
            googlemap_raw_to_silver, build_blog_entity_mapping, build_blog_search, blog_search_full_pipeline,
            load_googlemap_sentiment,
            import_blog_bronze,
            load_blog_silver,
            load_blog_ner_silver,
            blog_raw_to_silver,
            mia_raw_to_silver,
            build_dashboard_current,
            dashboard_current_pipeline,
            weather_history_pipeline,
            collect_google_trends_daily,
            load_google_trends_daily,
            google_trends_daily_pipeline,
            import_events_bronze,
            load_tourism_events,
            events_raw_to_silver,
            import_vexere_bronze,
            load_vexere_transport,
            vexere_raw_to_silver,
            find_place_matches,
            build_resolved_places,
            place_resolution_pipeline,
            load_places,
            load_tripadvisor_places,
            load_foody_places,
            load_tiktok_silver,
            load_booking_places,
            osm_pipeline,
            osm_geography_pipeline,
            load_osm_geographic_assignment,
            ingest_osm_bronze,
            load_osm_silver,
            observe_current_v2,
            plan_gold,
            plan_tripadvisor_gold,
            build_dim_geography,
            build_tripadvisor_gold,
            load_multisource_silver_v2,
            load_tripadvisor_silver_v2,
            index_qdrant,
            import_bronze,
            load_dashboard_silver,
            load_vexere_silver,
            build_dashboard_gold,
            load_region_province,
            load_destination,
        ],
        resources={"observer": ObservationResource()},
    )
