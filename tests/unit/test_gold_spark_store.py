from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from travel_intelligence.gold.spark_store import SparkGoldStore


@dataclass(frozen=True)
class _Field:
    name: str


@dataclass(frozen=True)
class _Schema:
    fields: tuple[_Field, ...]


@dataclass(frozen=True)
class _Table:
    schema: _Schema


class _Frame:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.views: list[str] = []

    def createOrReplaceTempView(self, view: str) -> None:
        self.views.append(view)


class _Spark:
    def __init__(self) -> None:
        self.schema = _Schema((_Field("entity_sk"), _Field("release_id")))
        self.frames: list[_Frame] = []
        self.statements: list[str] = []

    def table(self, _name: str) -> _Table:
        return _Table(self.schema)

    def createDataFrame(
        self, rows: list[dict[str, Any]], *, schema: _Schema
    ) -> _Frame:
        assert schema == self.schema
        frame = _Frame(rows)
        self.frames.append(frame)
        return frame

    def sql(self, statement: str) -> None:
        self.statements.append(statement)


def test_legacy_gold_store_is_retired_before_any_query() -> None:
    import pytest

    spark = _Spark()
    with pytest.raises(RuntimeError, match="RETIRED"):
        SparkGoldStore(spark)
    assert spark.statements == []

