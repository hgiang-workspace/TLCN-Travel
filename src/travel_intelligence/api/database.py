"""Minimal read-only Trino access for canonical Gold v2 snapshots."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Protocol

import trino.dbapi

from travel_intelligence.api.config import ApiSettings


class GoldReadinessError(RuntimeError):
    """Base class for expected, safely reportable readiness failures."""


class TrinoUnavailableError(GoldReadinessError):
    """Raised when Trino cannot execute a query."""


class ReadOnlyDatabase(Protocol):
    def fetch_all(
        self, sql: str, parameters: Sequence[Any] = ()
    ) -> list[dict[str, Any]]: ...


class TrinoDatabase:
    """Open one Trino connection per small read-only operation."""

    def __init__(self, settings: ApiSettings) -> None:
        self._settings = settings

    def fetch_all(
        self, sql: str, parameters: Sequence[Any] = ()
    ) -> list[dict[str, Any]]:
        _assert_read_only(sql)
        connection = None
        cursor = None
        try:
            connection = trino.dbapi.connect(
                host=self._settings.trino_host,
                port=self._settings.trino_port,
                user=self._settings.trino_user,
                catalog=self._settings.trino_catalog,
                schema=self._settings.trino_schema,
                http_scheme=self._settings.trino_http_scheme,
                request_timeout=self._settings.trino_request_timeout_seconds,
            )
            cursor = connection.cursor()
            cursor.execute(sql, tuple(parameters))
            names = tuple(column[0] for column in (cursor.description or ()))
            return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
        except Exception as exc:
            raise TrinoUnavailableError("Trino query failed") from exc
        finally:
            if cursor is not None:
                cursor.close()
            if connection is not None:
                connection.close()


def verify_tripadvisor_gold(
    database: ReadOnlyDatabase, settings: ApiSettings
) -> None:
    """Fail closed unless all four configured Gold v2 snapshots are queryable."""
    pins = (
        ("dim_place", settings.tripadvisor_dim_place_snapshot),
        ("dim_geography", settings.tripadvisor_dim_geography_snapshot),
        ("fact_place_overview", settings.tripadvisor_overview_snapshot),
        ("fact_place_aspect", settings.tripadvisor_aspect_snapshot),
    )
    for table, snapshot_id in pins:
        rows = database.fetch_all(
            f"SELECT count(*) AS row_count FROM travel.gold_v2.{table} "
            "FOR VERSION AS OF ?",
            (snapshot_id,),
        )
        if len(rows) != 1 or int(rows[0]["row_count"]) <= 0:
            raise GoldReadinessError(
                f"configured Gold v2 snapshot is unavailable: {table}"
            )


def _assert_read_only(sql: str) -> None:
    statement = sql.strip().removesuffix(";").strip()
    if ";" in statement:
        raise ValueError("multiple SQL statements are not allowed")
    first = statement.split(maxsplit=1)[0].upper() if statement else ""
    if first not in {"SELECT", "WITH", "SHOW", "DESCRIBE", "EXPLAIN"}:
        raise ValueError("only read-only SQL statements are allowed")


__all__ = [
    "GoldReadinessError",
    "TrinoDatabase",
    "TrinoUnavailableError",
    "verify_tripadvisor_gold",
]
