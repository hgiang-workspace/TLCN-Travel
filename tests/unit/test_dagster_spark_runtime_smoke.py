"""Runtime probe must always close Spark and use catalog read operations only."""

import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.smoke import dagster_spark_runtime as runner  # noqa: E402


@pytest.fixture
def spark(monkeypatch):
    session = Mock(version="3.5.9")
    probe = session.sparkContext.parallelize.return_value.map.return_value
    probe.collect.return_value = [(3, 11, 18)]
    session.sql.return_value.collect.return_value = [
        SimpleNamespace(namespace="gold_v2")
    ]
    monkeypatch.setitem(
        sys.modules,
        "scripts.smoke.spark_iceberg_smoke",
        SimpleNamespace(build_spark=lambda: session),
    )
    return session


def test_probe_reads_catalog_and_closes_session(spark, capsys):
    runner.main()
    result = json.loads(capsys.readouterr().out)
    assert result["writes_authorized"] is False
    assert result["executor_python"] == [[3, 11, 18]]
    spark.sql.assert_called_once_with("SHOW NAMESPACES IN travel")
    spark.stop.assert_called_once()


def test_catalog_failure_fails_without_masking_it(spark):
    spark.sql.side_effect = RuntimeError("catalog unavailable")
    with pytest.raises(RuntimeError, match="catalog unavailable"):
        runner.main()
    spark.stop.assert_called_once()


def test_incompatible_executor_stops_before_catalog(spark):
    probe = spark.sparkContext.parallelize.return_value.map.return_value
    probe.collect.return_value = [(3, 10, 0)]
    with pytest.raises(RuntimeError, match="Python"):
        runner.main()
    spark.sql.assert_not_called()
    spark.stop.assert_called_once()
