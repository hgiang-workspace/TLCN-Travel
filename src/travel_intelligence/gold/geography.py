"""Travel-geography taxonomy validation and deterministic Gold SCD2 planning."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from travel_intelligence.silver.province import TravelGeographyTaxonomy

DIM_GEOGRAPHY_COLUMNS = (
    "geography_sk",
    "geo_id",
    "geo_name",
    "geo_kind",
    "effective_from_utc",
    "effective_to_utc",
    "is_current",
)


class GeographyError(ValueError):
    """Raised when a geography taxonomy or SCD2 transition is invalid."""


@dataclass(frozen=True)
class GeographyPlan:
    inserts: tuple[Mapping[str, Any], ...]
    closes: tuple[Mapping[str, Any], ...]
    status: str


def utc_timestamp(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise GeographyError("effective timestamp must be UTC-aware")
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def _as_utc(value: Any) -> datetime:
    if not isinstance(value, datetime):
        raise GeographyError("geography timestamp must be a datetime")
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def validate_scd2(rows: Iterable[Mapping[str, Any]]) -> None:
    seen_sk: set[int] = set()
    grouped: dict[str, list[Mapping[str, Any]]] = {}
    for row in rows:
        if set(row) != set(DIM_GEOGRAPHY_COLUMNS):
            raise GeographyError("dim_geography row schema is invalid")
        sk = row["geography_sk"]
        if isinstance(sk, bool) or not isinstance(sk, int) or sk <= 0:
            raise GeographyError("geography_sk must be a positive BIGINT")
        if sk in seen_sk:
            raise GeographyError("geography_sk must not be reused")
        seen_sk.add(sk)
        if not all(
            isinstance(row[key], str) and row[key]
            for key in ("geo_id", "geo_name", "geo_kind")
        ):
            raise GeographyError("geography business fields must be non-empty")
        start = _as_utc(row["effective_from_utc"])
        end = row["effective_to_utc"]
        current = row["is_current"]
        if not isinstance(current, bool):
            raise GeographyError("is_current must be boolean")
        if (end is None) != current:
            raise GeographyError("is_current must equal effective_to_utc IS NULL")
        if end is not None and _as_utc(end) <= start:
            raise GeographyError("SCD2 interval must be positive")
        grouped.setdefault(str(row["geo_id"]), []).append(row)
    for versions in grouped.values():
        ordered = sorted(versions, key=lambda row: _as_utc(row["effective_from_utc"]))
        if sum(bool(row["is_current"]) for row in ordered) > 1:
            raise GeographyError("at most one current geography version is allowed")
        for prior, current in zip(ordered, ordered[1:], strict=False):
            prior_end = prior["effective_to_utc"]
            current_start = _as_utc(current["effective_from_utc"])
            if prior_end is None or _as_utc(prior_end) > current_start:
                raise GeographyError("overlapping geography SCD2 intervals")


def plan_scd2(
    existing_rows: Iterable[Mapping[str, Any]],
    taxonomy: TravelGeographyTaxonomy,
    *,
    effective_at: datetime,
) -> GeographyPlan:
    """Plan a no-overwrite SCD2 transition for one flat travel taxonomy."""
    timestamp = utc_timestamp(effective_at)
    existing = tuple(dict(row) for row in existing_rows)
    validate_scd2(existing)
    desired = {item.geo_id: item for item in taxonomy.geographies}
    current = {
        str(row["geo_id"]): row for row in existing if bool(row["is_current"])
    }
    if not existing:
        inserts = tuple(
            {
                "geography_sk": index,
                "geo_id": item.geo_id,
                "geo_name": item.geo_name,
                "geo_kind": item.geo_kind,
                "effective_from_utc": timestamp,
                "effective_to_utc": None,
                "is_current": True,
            }
            for index, item in enumerate(
                sorted(taxonomy.geographies, key=lambda item: item.geo_id), start=1
            )
        )
        return GeographyPlan(inserts, (), "INITIAL")

    closes: list[dict[str, Any]] = []
    changed_or_new: list[str] = []
    for geo_id, row in sorted(current.items()):
        definition = desired.get(geo_id)
        changed = definition is None or (
            row["geo_name"] != definition.geo_name
            or row["geo_kind"] != definition.geo_kind
        )
        if not changed:
            continue
        if timestamp <= _as_utc(row["effective_from_utc"]).replace(tzinfo=None):
            raise GeographyError("effective timestamp must advance current version")
        closes.append(
            {
                **row,
                "effective_to_utc": timestamp,
                "is_current": False,
            }
        )
        if definition is not None:
            changed_or_new.append(geo_id)
    changed_or_new.extend(sorted(set(desired) - set(current)))
    next_sk = max(int(row["geography_sk"]) for row in existing) + 1
    inserts = []
    for geo_id in sorted(changed_or_new):
        definition = desired[geo_id]
        inserts.append(
            {
                "geography_sk": next_sk,
                "geo_id": definition.geo_id,
                "geo_name": definition.geo_name,
                "geo_kind": definition.geo_kind,
                "effective_from_utc": timestamp,
                "effective_to_utc": None,
                "is_current": True,
            }
        )
        next_sk += 1
    status = "SKIP_IDENTICAL" if not inserts and not closes else "SCD2_CHANGE"
    candidate = (*existing, *inserts)
    closed_ids = {int(row["geography_sk"]): row for row in closes}
    candidate = tuple(
        closed_ids.get(int(row["geography_sk"]), row) for row in candidate
    )
    validate_scd2(candidate)
    return GeographyPlan(tuple(inserts), tuple(closes), status)


def transition_rows(
    plan: GeographyPlan,
) -> tuple[Mapping[str, Any], ...]:
    """Rows for one Iceberg MERGE, keyed by persistent geography_sk."""
    return tuple(
        sorted(
            (*plan.closes, *plan.inserts), key=lambda row: int(row["geography_sk"])
        )
    )


__all__ = [
    "DIM_GEOGRAPHY_COLUMNS",
    "GeographyError",
    "GeographyPlan",
    "plan_scd2",
    "transition_rows",
    "utc_timestamp",
    "validate_scd2",
]
