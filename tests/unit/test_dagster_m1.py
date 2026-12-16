"""Read-only M1 table observations; fixtures require no live services."""

from pathlib import Path
from unittest.mock import Mock

import pytest

dg = pytest.importorskip("dagster", reason="use isolated infra/dagster requirements")

from orchestration.dagster.definitions import (  # noqa: E402
    defs,
    observe_current_v2,
    observe_states,
    table_assets,
)
from orchestration.dagster.resources import ObservationResource  # noqa: E402
from orchestration.dagster.gold_assets import GOLD_SOURCES  # noqa: E402
from orchestration.dagster.silver_assets import ASSET_KEYS  # noqa: E402

TABLES = (
    ("gold_v2", "dim_geography"),
    ("gold_v2", "dim_place"),
    ("gold_v2", "fact_place_aspect"),
    ("silver_v2", "review"),
    ("silver_v2", "source_place"),
    ("silver_v2", "review_aspect_sentiment"),
)
COLUMNS = [
    {
        "column_name": "place_id",
        "data_type": "varchar",
        "is_nullable": "YES",
        "ordinal_position": 1,
    }
]


@pytest.mark.parametrize("created", [False, True])
def test_definitions_one_asset_per_physical_table(monkeypatch, created):
    tables = TABLES + (("silver_v2", "foody_place"),)
    if created:
        tables += tuple(("silver_v2", table) for table in ASSET_KEYS)
        tables += tuple(("gold_v2", table) for table in GOLD_SOURCES)
        tables += tuple(
            ("gold_v2", name)
            for name in (
                "region", "province", "destination", "destination_boundary",
                "osm_place_destination",
            )
        )
    monkeypatch.setattr(ObservationResource, "discover_tables", lambda _: tables)
    loaded = defs()
    dg.Definitions.validate_loadable(loaded)
    assets = list(loaded.assets)
    expected = {f"iceberg/{s}/{t}" for s, t in TABLES} | {"iceberg/silver_v2/foody_place"}
    expected |= {key.to_user_string() for key in ASSET_KEYS.values()}
    expected |= {f"iceberg/gold_v2/{table}" for table in GOLD_SOURCES}
    expected |= {"iceberg/gold_v2/region", "iceberg/gold_v2/province"}
    expected.add("iceberg/gold_v2/destination")
    boundary = dg.AssetKey(["iceberg", "gold_v2", "destination_boundary"])
    assignment = dg.AssetKey(["iceberg", "gold_v2", "osm_place_destination"])
    expected.update({boundary.to_user_string(), assignment.to_user_string()})
    keys = [
        key.to_user_string()
        for asset in assets
        for key in (asset.keys if isinstance(asset, dg.AssetsDefinition) else {asset.key})
    ]
    from orchestration.dagster.osm_assets import OSM_KEYS
    assert set(keys) == expected | {"bronze_ingestion", "qdrant_generation"} | {
        key.to_user_string() for key in OSM_KEYS
    }
    assert len(keys) == len(set(keys))
    assert {job.name for job in loaded.jobs} == {
        "osm_pipeline",
        "osm_geography_pipeline",
        "load_osm_geographic_assignment",
        "ingest_osm_bronze",
        "load_osm_silver",
        "observe_current_v2",
        "import_bronze",
        "plan_gold",
        "plan_tripadvisor_gold",
        "build_dim_geography",
        "load_multisource_silver_v2",
        "load_tripadvisor_silver_v2",
        "index_qdrant",
        "build_tripadvisor_gold",
        "load_dashboard_silver",
        "load_vexere_silver",
        "build_dashboard_gold",
        "load_region_province",
        "load_destination",
    }
    destination = dg.AssetKey(["iceberg", "gold_v2", "destination"])
    destination_job = loaded.resolve_job_def("load_destination")
    assert destination_job.asset_layer.executable_asset_keys == {destination}
    assert len(destination_job.graph.node_defs) == 1
    dg.validate_run_config(destination_job, {})
    destination_asset = next(
        a for a in assets if isinstance(a, dg.AssetsDefinition) and destination in a.keys
    )
    assert destination_asset.asset_deps[destination] == {
        dg.AssetKey(["iceberg", "gold_v2", "province"])
    }
    assert destination_asset.metadata_by_key[destination]["merge_key"] == "destination_id"
    job = loaded.resolve_job_def("load_dashboard_silver")
    assert len(job.graph.node_defs) == 7
    assert job.asset_layer.executable_asset_keys == set(ASSET_KEYS.values()) - {
        ASSET_KEYS["google_trend"]
    }
    dg.validate_run_config(job, {})
    video = ASSET_KEYS["tiktok_video_reviewed"]
    comment = ASSET_KEYS["tiktok_comment_reviewed"]
    route = ASSET_KEYS["vexere_offer"]
    reviewed = ASSET_KEYS["vexere_offer_reviewed"]
    vexere_job = loaded.resolve_job_def("load_vexere_silver")
    assert vexere_job.asset_layer.executable_asset_keys == {route, reviewed}
    dg.validate_run_config(vexere_job, {})
    bronze = dg.AssetKey("bronze_ingestion")
    deps = {
        key: parents
        for asset in assets if isinstance(asset, dg.AssetsDefinition)
        for key, parents in asset.asset_deps.items()
    }
    refs = {destination, dg.AssetKey(["iceberg", "gold_v2", "province"])}
    assert deps[boundary] == refs | {OSM_KEYS[0]}
    assert deps[assignment] == refs | {boundary, OSM_KEYS[-1]}
    for name, selection in [
        ("osm_geography_pipeline", {boundary, assignment}),
        ("load_osm_geographic_assignment", {assignment}),
    ]:
        geography_job = loaded.resolve_job_def(name)
        assert geography_job.asset_layer.executable_asset_keys == selection
        dg.validate_run_config(geography_job, {})
    assert deps[video] == {bronze}
    assert deps[comment] == {bronze, video}
    assert deps[route] == {bronze}
    assert deps[reviewed] == {bronze}
    gold = loaded.resolve_job_def("build_dashboard_gold")
    assert len(gold.graph.node_defs) == 7
    assert gold.asset_layer.executable_asset_keys == {
        dg.AssetKey(["iceberg", "gold_v2", target]) for target in GOLD_SOURCES
    }
    dg.validate_run_config(gold, {})
    for target, (sources, _) in GOLD_SOURCES.items():
        key = dg.AssetKey(["iceberg", "gold_v2", target])
        if isinstance(sources, str):
            sources = (sources,)
        assert deps[key] == {ASSET_KEYS[source] for source in sources}
    assert not loaded.schedules and not loaded.sensors
    graph = {
        a.key.to_user_string(): {d.asset_key.to_user_string() for d in a.deps}
        for a in assets if isinstance(a, dg.AssetSpec)
    }
    assert graph["iceberg/gold_v2/dim_geography"] == set()
    assert graph["iceberg/gold_v2/dim_place"] == {"iceberg/silver_v2/source_place"}
    assert graph["iceberg/gold_v2/fact_place_aspect"] == {
        "iceberg/silver_v2/review",
        "iceberg/silver_v2/review_aspect_sentiment",
    }
    assert graph["iceberg/silver_v2/review"] == {"bronze_ingestion"}
    assert graph["qdrant_generation"] == {
        "iceberg/silver_v2/review",
        "iceberg/silver_v2/review_aspect_sentiment",
    }
    assert observe_current_v2.tags["dagster/max_retries"] == "0"
    assert observe_states.retry_policy.max_retries == 0


def test_discovery_uses_catalog_and_filters_only_v2(monkeypatch):
    db = Mock()
    db.fetch_all.return_value = [
        {"table_schema": s, "table_name": t} for s, t in reversed(TABLES)
    ]
    monkeypatch.setattr("orchestration.dagster.resources.TrinoDatabase", lambda _: db)
    assert ObservationResource().discover_tables() == tuple(sorted(TABLES))
    sql = db.fetch_all.call_args.args[0]
    assert "information_schema.tables" in sql and "BASE TABLE" in sql
    assert "('silver_v2', 'gold_v2')" in sql
    db.fetch_all.return_value *= 2
    with pytest.raises(ValueError, match="duplicate"):
        ObservationResource().discover_tables()
    with pytest.raises(ValueError, match="duplicate"):
        table_assets(TABLES + TABLES)


def test_discovery_failure_does_not_publish_fake_empty_inventory(monkeypatch):
    monkeypatch.setattr(
        ObservationResource, "discover_tables", Mock(side_effect=OSError)
    )
    with pytest.raises(OSError):
        defs()


def test_missing_non_iceberg_inputs_are_unknown(monkeypatch):
    monkeypatch.delenv("DAGSTER_BRONZE_PINS", raising=False)
    monkeypatch.delenv("QDRANT_GENERATION_STATE", raising=False)
    assert ObservationResource().bronze()["outcome"] == "UNKNOWN"
    assert ObservationResource().qdrant()["outcome"] == "UNKNOWN"


def test_schema_and_exact_file_count_without_scanning_rows(monkeypatch):
    db = Mock()
    db.fetch_all.side_effect = [
        COLUMNS,
        [{"row_count": 64, "delete_files": 0, "missing_counts": 0}],
    ]
    monkeypatch.setattr("orchestration.dagster.resources.TrinoDatabase", lambda _: db)
    r = ObservationResource().iceberg_table("gold_v2", "dim_geography")
    assert r["outcome"] == "PASS" and r["row_count"] == 64
    assert r["column_schema"] == COLUMNS
    assert r["observed_at_utc"].endswith("+00:00")
    first, second = db.fetch_all.call_args_list
    assert first.args[1] == ("gold_v2", "dim_geography")
    assert '"dim_geography$files"' in second.args[0]
    assert all(
        "FOR VERSION" not in c.args[0] and "count(*)" not in c.args[0]
        for c in db.fetch_all.call_args_list
    )
    assert not any(k in r for k in ("build_id", "snapshot_ids", "manifest_hash"))


@pytest.mark.parametrize("delete_files,missing_counts", [(1, 0), (0, 1)])
def test_unreliable_counts_remain_unknown(monkeypatch, delete_files, missing_counts):
    db = Mock()
    db.fetch_all.side_effect = [
        COLUMNS,
        [
            {
                "row_count": 99,
                "delete_files": delete_files,
                "missing_counts": missing_counts,
            }
        ],
    ]
    monkeypatch.setattr("orchestration.dagster.resources.TrinoDatabase", lambda _: db)
    r = ObservationResource().iceberg_table("gold_v2", "dim_place")
    assert r["outcome"] == "UNKNOWN" and r["row_count"] is None


@pytest.mark.parametrize("columns", [[], OSError("secret SQL")])
def test_missing_schema_is_unknown_without_sensitive_error(monkeypatch, columns):
    db = Mock()
    db.fetch_all.side_effect = [columns]
    monkeypatch.setattr("orchestration.dagster.resources.TrinoDatabase", lambda _: db)
    r = ObservationResource().iceberg_table("gold_v2", "dim_place")
    assert r["outcome"] == "UNKNOWN" and r["row_count"] is None
    assert "secret SQL" not in str(r)


def test_file_metadata_failure_keeps_schema(monkeypatch):
    db = Mock()
    db.fetch_all.side_effect = [COLUMNS, OSError("private SQL")]
    monkeypatch.setattr("orchestration.dagster.resources.TrinoDatabase", lambda _: db)
    r = ObservationResource().iceberg_table("gold_v2", "dim_place")
    assert r["outcome"] == "UNKNOWN" and r["column_schema"] == COLUMNS
    assert "private SQL" not in str(r)


@pytest.mark.parametrize(
    "schema,table",
    [
        ("silver", "review"),
        ("gold_v2", "dim_place;DROP"),
        ("gold_v2", "dim_place$history"),
    ],
)
def test_identifiers_rejected_before_query(schema, table):
    with pytest.raises(ValueError):
        ObservationResource().iceberg_table(schema, table)


def test_failure_stops_no_retry_or_later_reads():
    observer = Mock(spec=ObservationResource)
    observer.discover_tables.return_value = TABLES
    observer.bronze.side_effect = OSError("private credential")
    with dg.build_op_context(
        resources={"observer": dg.ResourceDefinition.hardcoded_resource(observer)}
    ) as context:
        with pytest.raises(dg.Failure, match="bronze_validation; OSError"):
            observe_states(context)
    observer.iceberg_table.assert_not_called()
    observer.bronze.assert_called_once()


def test_table_observations_have_native_metadata_not_materializations():
    observer = Mock(spec=ObservationResource)
    observer.discover_tables.return_value = TABLES
    observer.bronze.return_value = {"outcome": "UNKNOWN"}
    observer.qdrant.return_value = {"outcome": "UNKNOWN"}
    observer.iceberg_table.return_value = {
        "outcome": "PASS",
        "column_schema": COLUMNS,
        "row_count": 0,
    }
    with dg.build_op_context(
        resources={"observer": dg.ResourceDefinition.hardcoded_resource(observer)}
    ) as context:
        outcomes = observe_states(context)
        events = list(context.get_events())
    assert len(outcomes) == len(TABLES) + 2
    assert observer.iceberg_table.call_count == len(TABLES)
    assert all(isinstance(e, dg.AssetObservation) for e in events)
    tables = [e for e in events if e.asset_key.path[0] == "iceberg"]
    assert len(tables) == len(TABLES)
    assert all(e.metadata["dagster/row_count"].value == 0 for e in tables)
    assert all("dagster/column_schema" in e.metadata for e in tables)


def test_persistent_config_is_postgres_only_and_zero_retry():
    import yaml

    root = Path(__file__).resolve().parents[2]
    if not (root / "infra/dagster/dagster.yaml").exists():
        config_path = Path("/opt/dagster/home/dagster.yaml")
    else:
        config_path = root / "infra/dagster/dagster.yaml"
    config = yaml.safe_load(config_path.read_text())
    assert list(config["storage"]) == ["postgres"]
    assert (
        config["storage"]["postgres"]["postgres_db"]["scheme"] == "postgresql+psycopg2"
    )
    assert config["run_retries"] == {"enabled": False, "max_retries": 0}
    assert config["run_monitoring"]["enabled"] is False
    assert config["run_monitoring"]["max_resume_run_attempts"] == 0
    assert config["run_coordinator"]["config"]["max_concurrent_runs"] == 1


def test_actual_sqlalchemy_driver_is_psycopg2_without_connecting():
    from dagster_postgres.utils import get_conn_string
    from sqlalchemy import __version__, create_engine

    assert __version__.startswith("2.0.")
    url = get_conn_string(
        username="fixture",
        password="fixture",
        hostname="postgres",
        db_name="dagster_metadata",
        scheme="postgresql+psycopg2",
    )
    engine = create_engine(url)
    assert engine.dialect.driver == "psycopg2"
    assert engine.dialect.dbapi.__name__ == "psycopg2"
    engine.dispose()


def test_resource_module_has_no_processing_entrypoint_imports():
    import inspect

    import orchestration.dagster.resources as module

    code = inspect.getsource(module)
    for forbidden in [
        "run_native_enrichment",
        "MiniLMEmbedder(",
        "index_generation(",
        ".writeTo(",
        ".append(",
        ".save(",
        ".put_object(",
        ".activate(",
    ]:
        assert forbidden not in code
