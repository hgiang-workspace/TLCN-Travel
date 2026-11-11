"""Pinned Bronze assembly for the Foody, TikTok and Vexere Silver v2 load."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Mapping

from travel_intelligence.ingestion.bronze_read import (
    BronzeConsistencyError,
    BronzeObjectPin,
    BronzeSnapshotReader,
)
from travel_intelligence.sentiment.reuse_config import sha256_fingerprint
from travel_intelligence.silver.multisource_v2 import (
    MultiSourceBronzeRecord,
    PreparedMultiSourceRows,
    payload_hashes,
    prepare_multisource_rows,
    table_payload_hash,
)
from travel_intelligence.silver.normalization import _id

BUILD_CONTRACT_VERSION = "multisource-silver-v2-build-v1"
TRANSFORM_CONTRACT_VERSION = "multisource-silver-v2-transform-v1"
REQUIRED_SOURCES = frozenset({"foody", "tiktok", "vexere"})


@dataclass(frozen=True)
class MultiSourceSilverV2BuildInput:
    bronze_pins: tuple[BronzeObjectPin, ...]


@dataclass(frozen=True)
class MultiSourceSilverV2Assembly:
    build_id: str
    business_rows: PreparedMultiSourceRows
    source_record_rows: tuple[Mapping[str, Any], ...]
    data_quality_issue_rows: tuple[Mapping[str, Any], ...]
    row_counts: Mapping[str, int]
    payload_hashes: Mapping[str, str]


def _utc(value: Any) -> datetime:
    if not isinstance(value, datetime):
        raise BronzeConsistencyError("Bronze ingested_at must be a timestamp")
    if value.tzinfo is None or value.utcoffset() is None:
        raise BronzeConsistencyError("Bronze ingested_at must be timezone-aware")
    return value.astimezone(timezone.utc)


class MultiSourceSilverV2BuildAssembler:
    """Reuse the snapshot-pinned Bronze reader; never writes catalog state."""

    def __init__(self, bronze: BronzeSnapshotReader) -> None:
        self.bronze = bronze

    def assemble(
        self, build: MultiSourceSilverV2BuildInput
    ) -> MultiSourceSilverV2Assembly:
        if len(build.bronze_pins) != len(REQUIRED_SOURCES):
            raise BronzeConsistencyError(
                "exactly one pinned full Bronze v2 batch per source is required"
            )
        self.bronze.verify(build.bronze_pins)
        raw_rows = tuple(self.bronze.records(build.bronze_pins))
        observed_sources = {str(row["source_id"]) for row in raw_rows}
        if observed_sources != REQUIRED_SOURCES:
            raise BronzeConsistencyError("pinned Bronze source set is incomplete")
        build_id = sha256_fingerprint(
            {
                "contract_version": BUILD_CONTRACT_VERSION,
                "transform_contract_version": TRANSFORM_CONTRACT_VERSION,
                "bronze_objects": [
                    {
                        "manifest_key": pin.manifest_key,
                        "manifest_sha256": pin.manifest_sha256,
                        "parquet_key": pin.parquet_key,
                        "parquet_sha256": pin.parquet_sha256,
                    }
                    for pin in sorted(
                        build.bronze_pins, key=lambda item: item.manifest_key
                    )
                ],
            }
        )
        records = tuple(
            MultiSourceBronzeRecord.from_bronze_row(SimpleNamespace(**row))
            for row in raw_rows
        )
        business = prepare_multisource_rows(records)
        source_rows = []
        dq_rows = []
        for raw, record in sorted(
            zip(raw_rows, records, strict=True),
            key=lambda item: (
                item[1].source_id,
                item[1].batch_id,
                item[1].source_row_index,
            ),
        ):
            source_sk = record.source_record_sk
            source_rows.append(
                {
                    "source_record_sk": source_sk,
                    "source_id": record.source_id,
                    "batch_id": record.batch_id,
                    "source_row_index": record.source_row_index,
                    "bronze_object_uri": str(raw["bronze_object_uri"]),
                    "bronze_object_sha256": str(raw["bronze_object_sha256"]),
                    "payload_hash": str(raw["payload_hash"]),
                    "source_record_id": str(raw["source_record_id"]),
                    "source_uri": raw.get("source_uri"),
                    "ingested_at_utc": _utc(raw["ingested_at"]),
                    "quality_status": "accepted",
                    "silver_build_id": build_id,
                }
            )
            if (
                record.source_id == "vexere"
                and record.payload.get("duration_min") == 0
            ):
                issue_sk = _id(
                    "silver-data-quality-issue-v2",
                    source_sk,
                    "VEXERE_ZERO_DURATION",
                )
                dq_rows.append(
                    {
                        "quality_issue_sk": issue_sk,
                        "source_record_sk": source_sk,
                        "review_sk": None,
                        "validation_stage": "bronze_to_silver_v2",
                        "reason_code": "VEXERE_ZERO_DURATION",
                        "severity": "warning",
                        "evidence_id": issue_sk,
                        "silver_build_id": build_id,
                    }
                )
        source_rows_tuple = tuple(source_rows)
        dq_rows_tuple = tuple(dq_rows)
        counts = {
            "source_record": len(source_rows_tuple),
            **{name: len(rows) for name, rows in business.tables.items()},
            "data_quality_issue": len(dq_rows_tuple),
        }
        hashes = {
            "source_record": table_payload_hash(
                source_rows_tuple, ("source_record_sk",)
            ),
            **payload_hashes(business),
            "data_quality_issue": table_payload_hash(
                dq_rows_tuple, ("quality_issue_sk",)
            ),
        }
        expected = {
            "source_record": 3430,
            "foody_place": 2855,
            "tiktok_video": 186,
            "tiktok_comment": 1178,
            "vexere_offer": 389,
            "data_quality_issue": 2,
        }
        if counts != expected:
            raise BronzeConsistencyError(
                f"full Bronze v2 reconciliation mismatch: {counts!r}"
            )
        return MultiSourceSilverV2Assembly(
            build_id,
            business,
            source_rows_tuple,
            dq_rows_tuple,
            counts,
            hashes,
        )


__all__ = [
    "BUILD_CONTRACT_VERSION",
    "MultiSourceSilverV2Assembly",
    "MultiSourceSilverV2BuildAssembler",
    "MultiSourceSilverV2BuildInput",
    "TRANSFORM_CONTRACT_VERSION",
]
