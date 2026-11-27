#!/usr/bin/env python3
"""One-shot, explicitly authorized Phase 3E evidence and candidate commit."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
from io import BytesIO
from pathlib import Path
from typing import Any, Mapping

from minio import Minio

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.silver.plan_tripadvisor_v2_candidate import prepare_execution_plan
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.sentiment.reuse_evidence import (
    EvidenceWriteAuthorization,
    EvidenceWriteError,
    write_evidence,
)
from travel_intelligence.silver.candidate_writer import (
    PartialCommitError,
    SparkIcebergCandidateAdapter,
    WriteAuthorization,
    commit_candidate,
    mark_ready,
    plan_candidate,
    prepare_resume,
    validate_candidate,
    verify_candidate,
)
from travel_intelligence.silver.tripadvisor_v2 import SILVER_TABLES

SHA256 = re.compile(r"^sha256:[0-9a-f]{64}$")
EMPTY_PAYLOAD_HASH = (
    "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)


class MinioEvidenceStore:
    def __init__(self, client: Minio, bucket: str) -> None:
        self.client = client
        self.bucket = bucket

    def get(self, key: str) -> bytes | None:
        try:
            response = self.client.get_object(self.bucket, key)
        except Exception as exc:
            if getattr(exc, "code", None) in {"NoSuchKey", "NoSuchObject"}:
                return None
            raise
        try:
            return response.read()
        finally:
            response.close()
            response.release_conn()

    def put(self, key: str, data: bytes, content_type: str) -> None:
        self.client.put_object(
            self.bucket,
            key,
            BytesIO(data),
            len(data),
            content_type=content_type,
        )


def _args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest-key", action="append", required=True)
    parser.add_argument("--review-snapshot", type=int, required=True)
    parser.add_argument("--aspect-snapshot", type=int, required=True)
    parser.add_argument("--run-snapshot", type=int, required=True)
    parser.add_argument("--code-commit", required=True)
    parser.add_argument("--execution-manifest-timestamp", required=True)
    parser.add_argument("--expected-build-id", required=True)
    parser.add_argument("--expected-evidence-manifest-hash", required=True)
    parser.add_argument("--expected-candidate-manifest-hash", required=True)
    parser.add_argument("--mode", choices=("NEW", "RESUME"), required=True)
    parser.add_argument("--resume-snapshot", action="append", default=[])
    parser.add_argument("--execute-writes", action="store_true")
    return parser.parse_args()


def _validate_hashes(assembly: Any, evidence: Any, candidate: Any) -> None:
    values = [
        assembly.input_build_id,
        evidence.manifest_hash,
        candidate.manifest_hash,
        *(item.payload_hash for item in evidence.objects),
        *(item.object_sha256 for item in evidence.objects),
        *(value["payload_hash"] for value in candidate.table_payloads.values()),
    ]
    if any(SHA256.fullmatch(str(value)) is None for value in values):
        raise RuntimeError("execution manifest contains an invalid SHA-256")
    empty_tables = {
        name
        for name, value in candidate.table_payloads.items()
        if int(value["row_count"]) == 0
    }
    expected_empty = {
        "place_rating_aspect_observation",
        "place_price_observation",
        "data_quality_issue",
    }
    if empty_tables != expected_empty or any(
        candidate.table_payloads[name]["payload_hash"] != EMPTY_PAYLOAD_HASH
        for name in empty_tables
    ):
        raise RuntimeError("zero-row table hashes do not match canonical SHA-256")


def _parse_resume_snapshots(values: list[str]) -> dict[str, int]:
    snapshots: dict[str, int] = {}
    for value in values:
        table, separator, raw_snapshot = value.partition("=")
        if (
            not separator
            or table not in SILVER_TABLES
            or table in snapshots
            or not raw_snapshot.isdigit()
            or int(raw_snapshot) <= 0
        ):
            raise RuntimeError(f"invalid resume snapshot binding: {value}")
        snapshots[table] = int(raw_snapshot)
    return snapshots


def _assert_target_state(
    spark: Any, *, mode: str, resume_snapshots: Mapping[str, int]
) -> None:
    observed = {
        row.tableName for row in spark.sql("SHOW TABLES IN travel.silver_v2").collect()
    }
    if observed != set(SILVER_TABLES):
        raise RuntimeError("Silver v2 target table set changed after approval")
    if mode == "NEW" and resume_snapshots:
        raise RuntimeError("NEW mode does not accept resume snapshots")
    if mode == "RESUME" and (
        not resume_snapshots or set(resume_snapshots) >= set(SILVER_TABLES)
    ):
        raise RuntimeError("RESUME mode requires a proper snapshot subset")
    for table in SILVER_TABLES:
        qualified = f"travel.silver_v2.{table}"
        actual_snapshots = {
            int(row.snapshot_id)
            for row in spark.sql(
                f"SELECT snapshot_id FROM {qualified}.snapshots"
            ).collect()
        }
        if table in resume_snapshots:
            if actual_snapshots != {resume_snapshots[table]}:
                raise RuntimeError(f"resume snapshot state changed: {qualified}")
        elif spark.table(qualified).count() != 0 or actual_snapshots:
            raise RuntimeError(f"uncommitted target is not empty: {qualified}")


def _assert_evidence_collisions_are_safe(store: MinioEvidenceStore, plan: Any) -> None:
    for item in plan.objects:
        existing = store.get(item.object_key)
        if (
            existing is not None
            and ("sha256:" + hashlib.sha256(existing).hexdigest()) != item.object_sha256
        ):
            raise EvidenceWriteError("immutable evidence object collision")


def _validate_candidate_then_write_evidence(
    assembly: Any, candidate: Any, evidence: Any, store: MinioEvidenceStore
) -> tuple[Any, tuple[str, ...]]:
    """Guarantee candidate validation completes before the first evidence put."""
    build = validate_candidate(plan_candidate(assembly.rows, candidate))
    _assert_evidence_collisions_are_safe(store, evidence)
    keys = write_evidence(
        evidence,
        store,
        authorization=EvidenceWriteAuthorization(allow_evidence_writes=True),
    )
    return build, keys


def _verify_trino(candidate: Any, snapshot_ids: dict[str, int]) -> dict[str, Any]:
    database = TrinoDatabase(ApiSettings.from_env())
    verified = {}
    for table in SILVER_TABLES:
        snapshot_id = snapshot_ids[table]
        metadata = database.fetch_all(
            f'SELECT snapshot_id, summary FROM travel.silver_v2."{table}$snapshots" '
            "WHERE snapshot_id = ?",
            (snapshot_id,),
        )
        rows = database.fetch_all(
            f"SELECT count(*) AS row_count, "
            "count_if(silver_build_id = ?) AS owned_rows "
            f"FROM travel.silver_v2.{table} FOR VERSION AS OF ?",
            (candidate.build_id, snapshot_id),
        )
        expected = int(candidate.table_payloads[table]["row_count"])
        if (
            len(metadata) != 1
            or len(rows) != 1
            or int(rows[0]["row_count"]) != expected
            or int(rows[0]["owned_rows"]) != expected
        ):
            raise RuntimeError(f"Trino snapshot verification failed for {table}")
        if (
            expected == 0
            and metadata[0]["summary"].get("silver.build-id") != candidate.build_id
        ):
            raise RuntimeError(f"empty snapshot ownership failed for {table}")
        verified[table] = {
            "snapshot_id": snapshot_id,
            "row_count": expected,
            "owned_rows": expected,
        }
    return verified


def run(args: argparse.Namespace, *, silver_reader_type=None) -> None:
    """Execute the shared, manifest-gated Silver v2 candidate commit."""
    from scripts.smoke.spark_iceberg_smoke import build_spark

    plan_options = (
        {} if silver_reader_type is None else {"silver_reader_type": silver_reader_type}
    )
    assembly, evidence, candidate, _ = prepare_execution_plan(args, **plan_options)
    _validate_hashes(assembly, evidence, candidate)
    expected = (
        args.expected_build_id,
        args.expected_evidence_manifest_hash,
        args.expected_candidate_manifest_hash,
    )
    actual = (
        assembly.input_build_id,
        evidence.manifest_hash,
        candidate.manifest_hash,
    )
    if actual != expected:
        raise RuntimeError(f"approved execution manifest mismatch: {actual!r}")

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        adapter = SparkIcebergCandidateAdapter(spark)
        resume_snapshots = _parse_resume_snapshots(args.resume_snapshot)
        build = validate_candidate(plan_candidate(assembly.rows, candidate))
        adapter.validate_physical_rows(assembly.rows)
        _assert_target_state(spark, mode=args.mode, resume_snapshots=resume_snapshots)
        if args.mode == "RESUME":
            build = prepare_resume(build, adapter, resume_snapshots)
        minio = Minio(
            os.getenv("MINIO_ENDPOINT", "127.0.0.1:9000"),
            access_key=os.environ["MINIO_ROOT_USER"],
            secret_key=os.environ["MINIO_ROOT_PASSWORD"],
            secure=False,
        )
        evidence_store = MinioEvidenceStore(
            minio, os.getenv("MINIO_BUCKET", "travel-lakehouse")
        )
        _assert_evidence_collisions_are_safe(evidence_store, evidence)
        if not args.execute_writes:
            print(
                json.dumps(
                    {
                        "active": False,
                        "build_id": candidate.build_id,
                        "candidate_manifest_hash": candidate.manifest_hash,
                        "evidence_manifest_hash": evidence.manifest_hash,
                        "mode": args.mode,
                        "physical_schema_compatible": True,
                        "remaining_tables": [
                            table
                            for table in SILVER_TABLES
                            if table not in resume_snapshots
                        ],
                        "resume_snapshot_ids": resume_snapshots,
                        "state": build.state.value,
                        "writes_authorized": False,
                    },
                    sort_keys=True,
                )
            )
            return
        evidence_keys = write_evidence(
            evidence,
            evidence_store,
            authorization=EvidenceWriteAuthorization(allow_evidence_writes=True),
        )
        try:
            committed = commit_candidate(
                build,
                adapter,
                authorization=WriteAuthorization(allow_candidate_writes=True),
            )
        except PartialCommitError as exc:
            print(
                json.dumps(
                    {
                        "state": exc.build.state.value,
                        "snapshot_ids": dict(exc.build.snapshot_ids),
                        "evidence_keys": evidence_keys,
                        "recovery_required": True,
                    },
                    sort_keys=True,
                )
            )
            raise
        try:
            verified = verify_candidate(committed, adapter)
            ready, ready_manifest = mark_ready(verified)
            trino = _verify_trino(candidate, dict(ready.snapshot_ids))
        except Exception:
            print(
                json.dumps(
                    {
                        "state": committed.state.value,
                        "snapshot_ids": dict(committed.snapshot_ids),
                        "evidence_keys": evidence_keys,
                        "recovery_required": True,
                    },
                    sort_keys=True,
                )
            )
            raise
        print(
            json.dumps(
                {
                    "build_id": candidate.build_id,
                    "candidate_manifest_hash": candidate.manifest_hash,
                    "evidence_manifest_hash": evidence.manifest_hash,
                    "evidence_keys": evidence_keys,
                    "ready_manifest_hash": ready_manifest.manifest_hash,
                    "snapshot_ids": dict(ready.snapshot_ids),
                    "state": ready.state.value,
                    "trino": trino,
                    "active": False,
                },
                sort_keys=True,
            )
        )
    finally:
        spark.stop()


def main() -> None:
    raise RuntimeError(
        "RETIRED: legacy Silver/Gold execution is disabled; "
        "use native v2 and v2 builders"
    )


if __name__ == "__main__":
    main()
