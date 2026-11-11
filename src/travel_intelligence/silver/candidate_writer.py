"""Staged TripAdvisor Silver v2 candidate commits; never activates a release."""

from __future__ import annotations

import math
import os
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any, Mapping, Protocol, Sequence

from travel_intelligence.common.atomic_json import write_json
from travel_intelligence.sentiment.reuse_config import sha256_fingerprint
from travel_intelligence.silver.tripadvisor_v2 import (
    KEYS,
    SILVER_TABLES,
    CandidateManifest,
    PreparedSilverRows,
    table_payload_hash,
    validate_candidate_rows,
)


class CandidateState(StrEnum):
    PLANNED = "PLANNED"
    VALIDATED = "VALIDATED"
    WRITING = "WRITING"
    COMMITTED = "COMMITTED"
    VERIFIED = "VERIFIED"
    READY = "READY"


class CandidateWriteError(RuntimeError):
    """A candidate failed closed before becoming READY."""


class PartialCommitError(CandidateWriteError):
    def __init__(self, message: str, build: CandidateBuild) -> None:
        super().__init__(message)
        self.build = build


@dataclass(frozen=True)
class WriteAuthorization:
    allow_candidate_writes: bool = False


@dataclass(frozen=True)
class TableValidation:
    table: str
    row_count: int
    distinct_keys: int
    payload_hash: str
    nullability_violations: int = 0
    foreign_key_violations: int = 0
    temporal_violations: int = 0


@dataclass(frozen=True)
class CandidateBuild:
    manifest: CandidateManifest
    rows: PreparedSilverRows
    state: CandidateState
    validations: Mapping[str, TableValidation]
    snapshot_ids: Mapping[str, int]
    verified_tables: tuple[str, ...] = ()


@dataclass(frozen=True)
class ReadyCandidateManifest:
    candidate_manifest_hash: str
    build_id: str
    state: str
    table_snapshots: Mapping[str, int]
    table_payloads: Mapping[str, Mapping[str, Any]]
    evidence_manifest_hash: str
    manifest_hash: str


@dataclass(frozen=True)
class OrphanSnapshot:
    table: str
    snapshot_id: int
    build_id: str


class IcebergCandidateAdapter(Protocol):
    def commit_table(
        self,
        table: str,
        rows: Sequence[Mapping[str, Any]],
        *,
        build_id: str,
    ) -> int: ...

    def verify_snapshot(
        self,
        table: str,
        snapshot_id: int,
        *,
        build_id: str,
        row_count: int,
        payload_hash: str,
        rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> bool: ...


REQUIRED = {
    "source_record": (
        "source_record_sk",
        "source_id",
        "batch_id",
        "source_row_index",
        "bronze_object_uri",
        "bronze_object_sha256",
        "payload_hash",
        "ingested_at_utc",
        "quality_status",
        "silver_build_id",
    ),
    "source_place": (
        "source_place_version_sk",
        "place_id",
        "source_id",
        "geo_mapping_status",
        "effective_from_utc",
        "is_current",
        "attribute_hash",
        "first_seen_source_record_sk",
        "silver_build_id",
    ),
    "source_record_place": (
        "source_record_place_sk",
        "source_record_sk",
        "mapping_version",
        "mapping_status",
        "decided_at_utc",
        "silver_build_id",
    ),
    "place_rating_observation": (
        "rating_observation_sk",
        "source_record_sk",
        "quality_status",
        "silver_build_id",
    ),
    "place_rating_aspect_observation": (
        "rating_aspect_observation_sk",
        "rating_observation_sk",
        "aspect_code_raw",
        "aspect_ordinal",
        "quality_status",
        "silver_build_id",
    ),
    "place_price_observation": (
        "price_observation_sk",
        "source_record_sk",
        "quality_status",
        "silver_build_id",
    ),
    "review": (
        "review_sk",
        "source_record_sk",
        "review_ordinal",
        "review_text",
        "quality_status",
        "dedup_status",
        "enrichment_generation_id",
        "silver_build_id",
    ),
    "review_sentiment": (
        "review_sk",
        "enrichment_generation_id",
        "sentiment_label",
        "input_text_hash",
        "model_id",
        "model_fingerprint",
        "config_fingerprint",
        "processing_run_id",
        "preprocessing_provenance",
        "silver_build_id",
    ),
    "review_aspect_sentiment": (
        "review_sk",
        "enrichment_generation_id",
        "aspect_code",
        "sentiment_label",
        "confidence",
        "mention_count",
        "aggregation_method",
        "input_text_hash",
        "taxonomy_version",
        "taxonomy_mapping_fingerprint",
        "taxonomy_provenance",
        "silver_build_id",
    ),
    "data_quality_issue": (
        "quality_issue_sk",
        "validation_stage",
        "reason_code",
        "severity",
        "silver_build_id",
    ),
}

PREDICTION_ID_COLUMNS = {
    "review_sentiment": ("review_sentiment_id", "legacy_review_sentiment_id"),
    "review_aspect_sentiment": (
        "aspect_sentiment_id",
        "legacy_aspect_sentiment_id",
    ),
}


def _is_utc(value: Any) -> bool:
    return (
        isinstance(value, datetime)
        and value.tzinfo is not None
        and value.utcoffset() is not None
        and value.astimezone(timezone.utc).utcoffset() == timezone.utc.utcoffset(None)
    )


def _validate_scd2(rows: Sequence[Mapping[str, Any]]) -> int:
    violations = 0
    by_place: dict[str, list[Mapping[str, Any]]] = {}
    for row in rows:
        by_place.setdefault(str(row["place_id"]), []).append(row)
    for versions in by_place.values():
        ordered = sorted(versions, key=lambda row: row["effective_from_utc"])
        if sum(bool(row["is_current"]) for row in ordered) != 1:
            violations += 1
        for previous, current in zip(ordered, ordered[1:], strict=False):
            if previous["effective_from_utc"] == current["effective_from_utc"]:
                violations += 1
            if previous.get("effective_to_utc") != current["effective_from_utc"]:
                violations += 1
        if ordered and ordered[-1].get("effective_to_utc") is not None:
            violations += 1
    return violations


def validate_integrity(
    rows: PreparedSilverRows, manifest: CandidateManifest
) -> Mapping[str, TableValidation]:
    validate_candidate_rows(rows)
    if set(manifest.table_payloads) != set(SILVER_TABLES):
        raise CandidateWriteError("manifest table set is incomplete")
    source_keys = {row["source_record_sk"] for row in rows.tables["source_record"]}
    rating_keys = {
        row["rating_observation_sk"] for row in rows.tables["place_rating_observation"]
    }
    review_keys = {row["review_sk"] for row in rows.tables["review"]}
    result: dict[str, TableValidation] = {}
    for table in SILVER_TABLES:
        values = rows.tables[table]
        if any(row.get("silver_build_id") != manifest.build_id for row in values):
            raise CandidateWriteError(f"candidate build ownership mismatch in {table}")
        nulls = sum(
            value is None or (isinstance(value, str) and not value)
            for row in values
            for field in REQUIRED[table]
            for value in (row.get(field),)
        )
        if table in PREDICTION_ID_COLUMNS:
            generic, legacy = PREDICTION_ID_COLUMNS[table]
            nulls += sum(
                bool(row.get(generic)) == bool(row.get(legacy)) for row in values
            )
        temporal = 0
        for row in values:
            for field in ("ingested_at_utc", "effective_from_utc", "decided_at_utc"):
                if field in row and not _is_utc(row[field]):
                    temporal += 1
        if table == "source_place":
            temporal += _validate_scd2(values)
        foreign = 0
        if table in {"source_place"}:
            foreign += sum(
                row["first_seen_source_record_sk"] not in source_keys for row in values
            )
        if table in {
            "source_record_place",
            "place_rating_observation",
            "place_price_observation",
            "review",
        }:
            foreign += sum(row["source_record_sk"] not in source_keys for row in values)
        if table == "place_rating_aspect_observation":
            foreign += sum(
                row["rating_observation_sk"] not in rating_keys for row in values
            )
        if table in {"review_sentiment", "review_aspect_sentiment"}:
            foreign += sum(row["review_sk"] not in review_keys for row in values)
        keys = {tuple(row[field] for field in KEYS[table]) for row in values}
        expected = manifest.table_payloads[table]
        actual_payload_hash = table_payload_hash(values, KEYS[table])
        if actual_payload_hash != expected["payload_hash"]:
            raise CandidateWriteError(f"manifest payload hash mismatch for {table}")
        validation = TableValidation(
            table,
            len(values),
            len(keys),
            actual_payload_hash,
            nulls,
            foreign,
            temporal,
        )
        if len(values) != int(expected["row_count"]):
            raise CandidateWriteError(f"manifest row count mismatch for {table}")
        if nulls or foreign or temporal or len(keys) != len(values):
            raise CandidateWriteError(f"candidate integrity failure in {table}")
        result[table] = validation
    return result


def plan_candidate(
    rows: PreparedSilverRows, manifest: CandidateManifest
) -> CandidateBuild:
    return CandidateBuild(manifest, rows, CandidateState.PLANNED, {}, {})


def validate_candidate(build: CandidateBuild) -> CandidateBuild:
    if build.state != CandidateState.PLANNED:
        raise CandidateWriteError("only a PLANNED candidate can be validated")
    return replace(
        build,
        state=CandidateState.VALIDATED,
        validations=validate_integrity(build.rows, build.manifest),
    )


def commit_candidate(
    build: CandidateBuild,
    adapter: IcebergCandidateAdapter,
    *,
    authorization: WriteAuthorization = WriteAuthorization(),
) -> CandidateBuild:
    if not authorization.allow_candidate_writes:
        raise CandidateWriteError("candidate writes require explicit authorization")
    if build.state not in {CandidateState.VALIDATED, CandidateState.WRITING}:
        raise CandidateWriteError("candidate must be VALIDATED or recoverable WRITING")
    snapshots = dict(build.snapshot_ids)
    writing = replace(build, state=CandidateState.WRITING, snapshot_ids=snapshots)
    for table in SILVER_TABLES:
        if table in snapshots:
            continue
        try:
            snapshots[table] = adapter.commit_table(
                table,
                build.rows.tables[table],
                build_id=build.manifest.build_id,
            )
        except Exception as exc:
            failed = replace(writing, snapshot_ids=dict(snapshots))
            raise PartialCommitError(
                f"candidate table commit failed: {table}", failed
            ) from exc
    return replace(writing, state=CandidateState.COMMITTED, snapshot_ids=snapshots)


def verify_candidate(
    build: CandidateBuild, adapter: IcebergCandidateAdapter
) -> CandidateBuild:
    if build.state != CandidateState.COMMITTED:
        raise CandidateWriteError("only a COMMITTED candidate can be verified")
    if set(build.snapshot_ids) != set(SILVER_TABLES):
        raise CandidateWriteError("candidate snapshot set is incomplete")
    verified = []
    for table in SILVER_TABLES:
        validation = build.validations[table]
        if not adapter.verify_snapshot(
            table,
            build.snapshot_ids[table],
            build_id=build.manifest.build_id,
            row_count=validation.row_count,
            payload_hash=validation.payload_hash,
            rows=build.rows.tables[table],
        ):
            raise CandidateWriteError(f"candidate snapshot mismatch for {table}")
        verified.append(table)
    return replace(
        build,
        state=CandidateState.VERIFIED,
        verified_tables=tuple(verified),
    )


def prepare_resume(
    build: CandidateBuild,
    adapter: IcebergCandidateAdapter,
    snapshot_ids: Mapping[str, int],
) -> CandidateBuild:
    """Verify an explicit partial snapshot map and prepare only missing commits."""
    if build.state != CandidateState.VALIDATED:
        raise CandidateWriteError("resume requires a VALIDATED candidate")
    if not snapshot_ids or not set(snapshot_ids) < set(SILVER_TABLES):
        raise CandidateWriteError("resume snapshot map must be a proper table subset")
    verified = []
    for table, snapshot_id in snapshot_ids.items():
        if not isinstance(snapshot_id, int) or snapshot_id <= 0:
            raise CandidateWriteError(f"invalid resume snapshot ID for {table}")
        validation = build.validations[table]
        try:
            matches = adapter.verify_snapshot(
                table,
                snapshot_id,
                build_id=build.manifest.build_id,
                row_count=validation.row_count,
                payload_hash=validation.payload_hash,
                rows=build.rows.tables[table],
            )
        except Exception as exc:
            raise CandidateWriteError(
                f"resume snapshot cannot be verified for {table}"
            ) from exc
        if not matches:
            raise CandidateWriteError(f"resume snapshot mismatch for {table}")
        verified.append(table)
    return replace(
        build,
        state=CandidateState.WRITING,
        snapshot_ids=dict(snapshot_ids),
        verified_tables=tuple(verified),
    )


def mark_ready(build: CandidateBuild) -> tuple[CandidateBuild, ReadyCandidateManifest]:
    if build.state != CandidateState.VERIFIED or set(build.verified_tables) != set(
        SILVER_TABLES
    ):
        raise CandidateWriteError("only a fully VERIFIED candidate can become READY")
    payload = {
        "candidate_manifest_hash": build.manifest.manifest_hash,
        "build_id": build.manifest.build_id,
        "state": CandidateState.READY.value,
        "table_snapshots": dict(sorted(build.snapshot_ids.items())),
        "table_payloads": build.manifest.table_payloads,
        "evidence_manifest_hash": build.manifest.evidence_manifest_hash,
    }
    ready_manifest = ReadyCandidateManifest(
        **payload, manifest_hash=sha256_fingerprint(payload)
    )
    if path := os.getenv("SILVER_READY_MANIFEST"):
        write_json(path, asdict(ready_manifest))
    return replace(build, state=CandidateState.READY), ready_manifest


def plan_orphan_cleanup(
    build: CandidateBuild, *, protected_snapshot_ids: Mapping[str, frozenset[int]]
) -> tuple[OrphanSnapshot, ...]:
    """Return cleanup candidates only; deletion needs separate authorization."""
    if build.state in {CandidateState.VERIFIED, CandidateState.READY}:
        return ()
    return tuple(
        OrphanSnapshot(table, snapshot_id, build.manifest.build_id)
        for table, snapshot_id in sorted(build.snapshot_ids.items())
        if snapshot_id not in protected_snapshot_ids.get(table, frozenset())
    )


def normalize_rows_for_spark(
    table: str, rows: Sequence[Mapping[str, Any]], schema: Any
) -> tuple[dict[str, Any], ...]:
    """Validate and normalize the simple physical types used by Silver v2."""
    if table not in SILVER_TABLES:
        raise CandidateWriteError("table is not in the Silver v2 allowlist")
    output = []
    prediction_columns = PREDICTION_ID_COLUMNS.get(table)
    for row in rows:
        normalized: dict[str, Any] = {}
        for field in schema.fields:
            value = row.get(field.name)
            if value is None and prediction_columns:
                generic, legacy = prediction_columns
                if field.name == generic:
                    value = row.get(legacy)
                elif field.name == legacy:
                    value = row.get(generic)
            if value is None:
                if not field.nullable:
                    raise CandidateWriteError(
                        f"non-nullable Spark field is missing: {table}.{field.name}"
                    )
                normalized[field.name] = None
                continue
            kind = field.dataType.simpleString()
            if kind == "double":
                if isinstance(value, bool) or not isinstance(value, (int, float)):
                    raise CandidateWriteError(
                        f"invalid Spark double value: {table}.{field.name}"
                    )
                converted = float(value)
                if not math.isfinite(converted):
                    raise CandidateWriteError(
                        f"non-finite Spark double value: {table}.{field.name}"
                    )
                normalized[field.name] = converted
            elif kind in {"bigint", "long"}:
                if isinstance(value, bool) or not isinstance(value, int):
                    raise CandidateWriteError(
                        f"invalid Spark bigint value: {table}.{field.name}"
                    )
                normalized[field.name] = value
            elif kind == "string":
                if not isinstance(value, str):
                    raise CandidateWriteError(
                        f"invalid Spark string value: {table}.{field.name}"
                    )
                normalized[field.name] = value
            elif kind == "boolean":
                if not isinstance(value, bool):
                    raise CandidateWriteError(
                        f"invalid Spark boolean value: {table}.{field.name}"
                    )
                normalized[field.name] = value
            elif kind == "timestamp":
                if not isinstance(value, datetime):
                    raise CandidateWriteError(
                        f"invalid Spark timestamp value: {table}.{field.name}"
                    )
                normalized[field.name] = value
            else:
                raise CandidateWriteError(
                    f"unsupported Silver v2 Spark type: {table}.{field.name}={kind}"
                )
        output.append(normalized)
    return tuple(output)


class SparkIcebergCandidateAdapter:
    """Explicit Spark adapter; construction alone cannot write anything."""

    def __init__(self, spark: Any, *, namespace: str = "travel.silver_v2") -> None:
        if spark.conf.get("spark.sql.session.timeZone") != "UTC":
            raise CandidateWriteError("Spark session timezone must be UTC")
        self.spark = spark
        self.namespace = namespace

    def validate_physical_rows(self, rows: PreparedSilverRows) -> None:
        """Fail before the first commit if any table cannot fit its Spark schema."""
        for table in SILVER_TABLES:
            schema = self.spark.table(f"{self.namespace}.{table}").schema
            normalize_rows_for_spark(table, rows.tables[table], schema)

    def commit_table(
        self, table: str, rows: Sequence[Mapping[str, Any]], *, build_id: str
    ) -> int:
        if table not in SILVER_TABLES:
            raise CandidateWriteError("table is not in the Silver v2 allowlist")
        qualified = f"{self.namespace}.{table}"
        before = {
            int(row.snapshot_id)
            for row in self.spark.sql(
                f"SELECT snapshot_id FROM {qualified}.snapshots"
            ).collect()
        }
        if rows:
            target_schema = self.spark.table(qualified).schema
            physical_rows = normalize_rows_for_spark(table, rows, target_schema)
            self.spark.createDataFrame(
                list(physical_rows), schema=target_schema
            ).writeTo(qualified).append()
        else:
            iceberg_table = (
                self.spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
                    self.spark._jsparkSession, qualified
                )
            )
            iceberg_table.newAppend().set("silver.build-id", build_id).commit()
        after = {
            int(row.snapshot_id)
            for row in self.spark.sql(
                f"SELECT snapshot_id FROM {qualified}.snapshots"
            ).collect()
        }
        created = after - before
        if len(created) != 1:
            raise CandidateWriteError(
                "table commit did not create exactly one snapshot"
            )
        return created.pop()

    def verify_snapshot(
        self,
        table: str,
        snapshot_id: int,
        *,
        build_id: str,
        row_count: int,
        payload_hash: str,
        rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> bool:
        qualified = f"{self.namespace}.{table}"
        frame = (
            self.spark.read.option("snapshot-id", snapshot_id)
            .format("iceberg")
            .load(qualified)
        )
        if row_count == 0:
            snapshots = self.spark.sql(
                f"SELECT summary FROM {qualified}.snapshots "
                f"WHERE snapshot_id = {int(snapshot_id)}"
            ).collect()
            if (
                len(snapshots) != 1
                or snapshots[0].summary.get("silver.build-id") != build_id
            ):
                return False
        candidate = frame.filter(frame.silver_build_id == build_id)
        if candidate.count() != row_count:
            return False
        materialized = [
            _attach_spark_utc(row.asDict(recursive=True)) for row in candidate.collect()
        ]
        if rows is None:
            return table_payload_hash(materialized, KEYS[table]) == payload_hash
        if table_payload_hash(rows, KEYS[table]) != payload_hash:
            return False
        target_schema = self.spark.table(qualified).schema
        expected_physical = normalize_rows_for_spark(table, rows, target_schema)
        return table_payload_hash(materialized, KEYS[table]) == table_payload_hash(
            expected_physical, KEYS[table]
        )


def _attach_spark_utc(value: Any) -> Any:
    """Spark returns configured-UTC timestamps as naive Python datetimes."""
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
    if isinstance(value, dict):
        return {key: _attach_spark_utc(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_attach_spark_utc(item) for item in value]
    return value


__all__ = [
    "CandidateBuild",
    "CandidateState",
    "CandidateWriteError",
    "IcebergCandidateAdapter",
    "OrphanSnapshot",
    "PartialCommitError",
    "ReadyCandidateManifest",
    "SparkIcebergCandidateAdapter",
    "TableValidation",
    "WriteAuthorization",
    "commit_candidate",
    "mark_ready",
    "normalize_rows_for_spark",
    "plan_candidate",
    "plan_orphan_cleanup",
    "prepare_resume",
    "validate_candidate",
    "validate_integrity",
    "verify_candidate",
]
