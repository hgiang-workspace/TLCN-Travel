"""Bootstrap runs fail closed and do not execute in default PLAN mode."""

import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.setup import bootstrap as host  # noqa: E402
from scripts.setup import iceberg_tables as tables  # noqa: E402


def test_repository_ddl_has_exact_table_inventory():
    ddl = tables.definitions()
    assert len(ddl) == 21
    assert len([t for t in ddl if ".silver_v2." in t]) == 14
    assert len([t for t in ddl if ".gold_v2." in t]) == 7
    assert "valid_from DATE NOT NULL" in ddl["travel.gold_v2.province"][0]
    assert set(ddl) >= {"travel.gold_v2.region", "travel.gold_v2.province"}
    assert ddl["travel.gold_v2.destination"][0].splitlines() == [
        "destination_id BIGINT NOT NULL,",
        "    name STRING NOT NULL,",
        "    destination_type STRING NOT NULL,",
        "    province_id STRING NOT NULL",
    ]
    assert (
        "legacy_review_sentiment_id" not in ddl["travel.silver_v2.review_sentiment"][0]
    )


@pytest.mark.parametrize("execute", [False, True])
@pytest.mark.parametrize("conflict", ["travel.gold_v2.b", "travel.gold_v2.destination"])
def test_all_schema_conflicts_checked_before_any_ddl(monkeypatch, execute, conflict):
    # Use Spark's schema JSON protocol without starting a Spark session.
    from pyspark.sql.types import LongType, StructField, StructType

    schema = StructType([StructField("id", LongType(), True)])
    spark = Mock()
    parser = spark._jsparkSession.sessionState.return_value.sqlParser.return_value
    parser.parseTableSchema.return_value.json.return_value = schema.json()
    monkeypatch.setattr(
        tables,
        "definitions",
        lambda: {
            "travel.gold_v2.a": ("id BIGINT", "CREATE TABLE a"),
            conflict: ("id BIGINT", "CREATE TABLE b"),
        },
    )
    spark.catalog.tableExists.side_effect = [False, True]
    spark.table.return_value.schema = StructType([])
    with pytest.raises(ValueError, match="Schema conflict") as error:
        tables.bootstrap(spark, execute=execute)
    assert ("migrate_destination_province.py" in str(error.value)) == (
        conflict == "travel.gold_v2.destination"
    )
    spark.sql.assert_not_called()


def test_default_host_plan_only_parses_config(monkeypatch):
    env = dict.fromkeys(
        (
            "DAGSTER_DB_PASSWORD",
            "ICEBERG_DB_USER",
            "ICEBERG_DB_PASSWORD",
            "MINIO_ROOT_USER",
            "MINIO_ROOT_PASSWORD",
        ),
        "fixture",
    )
    run = Mock(
        return_value=SimpleNamespace(
            stdout=json.dumps(
                {"name": "test", "services": {"dagster-code": {"environment": env}}}
            )
        )
    )
    monkeypatch.setattr(host, "run", run)
    monkeypatch.setattr(sys, "argv", ["bootstrap"])
    host.main()
    assert run.call_count == 1
    assert run.call_args.args[0][-3:] == ["config", "--format", "json"]


def test_placeholder_secrets_rejected_before_start(monkeypatch):
    run = Mock(
        return_value=SimpleNamespace(
            stdout=json.dumps(
                {
                    "name": "test",
                    "services": {
                        "dagster-code": {
                            "environment": {"DAGSTER_DB_PASSWORD": "replace-me"}
                        }
                    },
                }
            )
        )
    )
    monkeypatch.setattr(host, "run", run)
    monkeypatch.setattr(sys, "argv", ["bootstrap", "--execute"])
    with pytest.raises(ValueError, match="non-placeholder"):
        host.main()
    assert run.call_count == 1


@pytest.mark.parametrize("execute", [False, True])
def test_missing_table_creation_requires_execute_and_never_loads_data(
    monkeypatch, execute
):
    from pyspark.sql.types import LongType, StructField, StructType

    schema = StructType([StructField("id", LongType(), True)])
    spark = Mock()
    parser = spark._jsparkSession.sessionState.return_value.sqlParser.return_value
    parser.parseTableSchema.return_value.json.return_value = schema.json()
    spark.catalog.tableExists.return_value = False
    spark.table.return_value.schema = schema
    ddl = "CREATE TABLE travel.gold_v2.example (id BIGINT) USING iceberg"
    monkeypatch.setattr(
        tables, "definitions", lambda: {"travel.gold_v2.example": ("id BIGINT", ddl)}
    )
    result = tables.bootstrap(spark, execute=execute)
    assert result["data_writes"] is False
    if execute:
        assert result["created_tables"] == ["travel.gold_v2.example"]
        assert [call.args[0] for call in spark.sql.call_args_list] == [
            "CREATE NAMESPACE IF NOT EXISTS travel.gold_v2",
            ddl,
        ]
    else:
        assert result["created_tables"] == []
        spark.sql.assert_not_called()
