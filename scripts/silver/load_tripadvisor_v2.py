#!/usr/bin/env python3
"""Native TripAdvisor Silver v2 loader with read-only preflight by default."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.silver.commit_tripadvisor_v2_candidate import run as commit_candidate
from scripts.silver.plan_tripadvisor_v2_candidate import prepare_execution_plan
from travel_intelligence.sentiment.legacy_snapshot_migration import (
    PinnedLegacyMigrationReader,
)
from travel_intelligence.silver.tripadvisor_v2 import SILVER_TABLES

ROOT = Path(__file__).resolve().parents[2]
DDL = ROOT / "infra/spark/sql/silver_v2_tripadvisor_proposal.sql"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-key", action="append", required=True)
    parser.add_argument("--review-snapshot", type=int, required=True)
    parser.add_argument("--aspect-snapshot", type=int, required=True)
    parser.add_argument("--run-snapshot", type=int, required=True)
    parser.add_argument("--code-commit", required=True)
    parser.add_argument("--execution-manifest-timestamp", required=True)
    parser.add_argument("--expected-build-id")
    parser.add_argument("--expected-evidence-manifest-hash")
    parser.add_argument("--expected-candidate-manifest-hash")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--provision-only", action="store_true")
    mode.add_argument("--execute-writes", action="store_true")
    return parser.parse_args()


def ddl_statements(path: Path = DDL) -> tuple[str, ...]:
    content = "\n".join(
        line.split("--", 1)[0]
        for line in path.read_text(encoding="utf-8").splitlines()
    )
    statements = []
    for part in content.split(";"):
        statement = part.strip()
        if statement:
            statements.append(statement)
    if len(statements) != len(SILVER_TABLES) + 1:
        raise RuntimeError("TripAdvisor Silver v2 DDL is incomplete")
    return tuple(statements)


def provision_empty_targets() -> None:
    from scripts.smoke.spark_iceberg_smoke import build_spark

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        namespaces = {
            row.namespace for row in spark.sql("SHOW NAMESPACES IN travel").collect()
        }
        observed = set()
        if "silver_v2" in namespaces:
            observed = {
                row.tableName
                for row in spark.sql("SHOW TABLES IN travel.silver_v2").collect()
            }
            if not observed <= set(SILVER_TABLES):
                raise RuntimeError("existing Silver v2 table set is conflicting")
            for table in SILVER_TABLES:
                if table not in observed:
                    continue
                qualified = f"travel.silver_v2.{table}"
                snapshots = spark.sql(
                    f"SELECT snapshot_id FROM {qualified}.snapshots"
                ).collect()
                if snapshots or spark.table(qualified).limit(1).count():
                    raise RuntimeError("Silver v2 target is not empty")
        for statement in ddl_statements():
            if statement.startswith("CREATE TABLE"):
                table = statement.split("travel.silver_v2.", 1)[1].split()[0]
                if table in observed:
                    continue
            spark.sql(statement)
        observed = {
            row.tableName
            for row in spark.sql("SHOW TABLES IN travel.silver_v2").collect()
        }
        if observed != set(SILVER_TABLES):
            raise RuntimeError(
                "Silver v2 provisioning did not create the exact table set"
            )
    finally:
        spark.stop()


def main() -> None:
    args = parse_args()
    assembly, evidence, candidate, plan = prepare_execution_plan(
        args, silver_reader_type=PinnedLegacyMigrationReader
    )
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
    if not args.execute_writes and not args.provision_only:
        print(json.dumps(plan, ensure_ascii=False, sort_keys=True, default=str))
        return
    if any(value is None for value in expected):
        raise RuntimeError("execute-writes requires all three expected manifest hashes")
    if expected != actual:
        raise RuntimeError(f"approved execution manifest mismatch: {actual!r}")
    provision_empty_targets()
    args.mode = "NEW"
    args.resume_snapshot = []
    if args.provision_only:
        commit_candidate(args, silver_reader_type=PinnedLegacyMigrationReader)
        return
    commit_candidate(args, silver_reader_type=PinnedLegacyMigrationReader)


if __name__ == "__main__":
    main()
