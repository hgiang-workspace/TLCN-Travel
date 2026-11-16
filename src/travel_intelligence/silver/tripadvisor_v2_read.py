"""Pinned Bronze-only assembly for the active TripAdvisor Silver v2 path."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime
from typing import Any, Iterable, Mapping

from travel_intelligence.ingestion.bronze_read import (
    BronzeConsistencyError,
    BronzeObjectPin,
    BronzeSnapshotReader,
)
from travel_intelligence.silver.tripadvisor_v2 import (
    PreparedSilverRows,
    TripAdvisorBronzeRecord,
    build_scd2_versions,
    native_build_id,
    prepare_tripadvisor_rows,
    validate_candidate_rows,
)


def _parse_utc(value: Any) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise BronzeConsistencyError("Bronze ingested_at is timezone-naive")
        return value
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise BronzeConsistencyError("Bronze ingested_at is timezone-naive")
        return parsed
    raise BronzeConsistencyError("Bronze ingested_at is missing")


def _merge(parts: Iterable[PreparedSilverRows]) -> PreparedSilverRows:
    tables: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for part in parts:
        for table, values in part.tables.items():
            tables[table].extend(values)
    merged = {name: tuple(values) for name, values in tables.items()}
    merged["source_place"] = build_scd2_versions(merged["source_place"])
    result = PreparedSilverRows(merged)
    validate_candidate_rows(result)
    return result


class TripAdvisorSilverV2BuildAssembler:
    """Assemble immutable Bronze inputs; native enrichment is a later stage."""

    def __init__(self, bronze: BronzeSnapshotReader) -> None:
        self.bronze = bronze

    def assemble_bronze_only(
        self,
        bronze_pins: tuple[BronzeObjectPin, ...],
    ) -> tuple[PreparedSilverRows, str]:
        if not bronze_pins:
            raise BronzeConsistencyError("TripAdvisor Bronze input is missing")
        pins = tuple(sorted(bronze_pins, key=lambda pin: pin.manifest_key))
        if len({pin.manifest_key for pin in pins}) != len(pins):
            raise BronzeConsistencyError("duplicate Bronze manifest pins")
        self.bronze.verify(pins)
        build_id = native_build_id(pins)
        seen: set[tuple[str, int]] = set()
        prepared: list[PreparedSilverRows] = []
        for raw in self.bronze.records(pins):
            if raw.get("source_id") != "tripadvisor":
                raise BronzeConsistencyError("native Silver is TripAdvisor-only")
            identity = (str(raw["batch_id"]), int(raw["source_row_index"]))
            if identity in seen:
                raise BronzeConsistencyError("duplicate Bronze source occurrence")
            seen.add(identity)
            try:
                payload = json.loads(str(raw["payload_json"]))
            except json.JSONDecodeError as exc:
                raise BronzeConsistencyError("Bronze payload JSON is invalid") from exc
            if not isinstance(payload, dict):
                raise BronzeConsistencyError("Bronze payload must be an object")
            prepared.append(
                prepare_tripadvisor_rows(
                    TripAdvisorBronzeRecord(
                        batch_id=identity[0],
                        source_row_index=identity[1],
                        bronze_object_uri=str(raw["bronze_object_uri"]),
                        bronze_object_sha256=str(raw["bronze_object_sha256"]),
                        payload_hash=str(raw["payload_hash"]),
                        payload=payload,
                        ingested_at_utc=_parse_utc(raw.get("ingested_at")),
                        source_record_id=raw.get("source_record_id"),
                        source_uri=raw.get("source_uri"),
                    ),
                    build_id=build_id,
                )
            )
        if not prepared:
            raise BronzeConsistencyError("no TripAdvisor Bronze records found")
        return _merge(prepared), build_id


__all__ = ["TripAdvisorSilverV2BuildAssembler"]
