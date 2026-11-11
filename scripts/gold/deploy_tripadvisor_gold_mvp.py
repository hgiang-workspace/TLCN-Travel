#!/usr/bin/env python3
"""One-shot authorized deployment for the three TripAdvisor Gold MVP tables."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.gold.tripadvisor_mvp import (
    GOLD_KEYS,
    build_gold_frames,
    payload_hash,
    validate_and_collect,
)

TABLES = ("dim_place", "fact_place_overview", "fact_place_aspect")
DDL = (
    Path(__file__).resolve().parents[2]
    / "infra/spark/sql/gold_v2_tripadvisor_mvp_proposal.sql"
)
EXPECTED = {
    "dim_place": (
        4001,
        "sha256:1378455b8a4a6e08943bf0f30ad56ff9ea3cf08ab771582b524fbc98215921be",
    ),
    "fact_place_overview": (
        4001,
        "sha256:0809e7ed570b1a909259727d39e77c4e0c998855865a9bfa03ed597deb41d625",
    ),
    "fact_place_aspect": (
        12137,
        "sha256:87df39a122755afda5339caa36f201f4202ac52045573022f6bd1b2e0548c350",
    ),
}


def parse_binding(value: str) -> tuple[str, int]:
    table, separator, raw = value.partition("=")
    if not separator or not raw.isdigit() or int(raw) <= 0:
        raise argparse.ArgumentTypeError("snapshot must be table=positive_id")
    return table, int(raw)


def args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument(
        "--snapshot", action="append", type=parse_binding, required=True
    )
    parser.add_argument("--expected-gold-build-id", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    return parser.parse_args()


def _statements() -> tuple[str, ...]:
    lines = [
        line.split("--", 1)[0] for line in DDL.read_text(encoding="utf-8").splitlines()
    ]
    return tuple(
        statement.strip()
        for statement in "\n".join(lines).split(";")
        if statement.strip()
    )


def _snapshot_ids(spark, table: str) -> set[int]:
    qualified = f"travel.gold_v2.{table}"
    return {
        int(row.snapshot_id)
        for row in spark.sql(f"SELECT snapshot_id FROM {qualified}.snapshots").collect()
    }


def main() -> None:
    from scripts.smoke.spark_iceberg_smoke import build_spark

    parsed = args()
    snapshots = dict(parsed.snapshot)
    if len(snapshots) != len(parsed.snapshot):
        raise RuntimeError("duplicate Silver snapshot binding")
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    committed: dict[str, int] = {}
    try:
        build_id, frames = build_gold_frames(spark, snapshots, parsed.silver_build_id)
        result = validate_and_collect(build_id, frames)
        if build_id != parsed.expected_gold_build_id:
            raise RuntimeError("Gold build ID mismatch")
        if any(
            result.row_counts[table] != EXPECTED[table][0]
            or result.payload_hashes[table] != EXPECTED[table][1]
            for table in TABLES
        ):
            raise RuntimeError("approved Gold count or payload hash mismatch")
        schemas = {
            row.namespace for row in spark.sql("SHOW NAMESPACES IN travel").collect()
        }
        namespace_exists = "gold_v2" in schemas
        if namespace_exists:
            existing_tables = {
                row.tableName
                for row in spark.sql("SHOW TABLES IN travel.gold_v2").collect()
            }
            if existing_tables != set(TABLES):
                raise RuntimeError("travel.gold_v2 table set conflicts with deployment")
            for table in TABLES:
                if spark.table(f"travel.gold_v2.{table}").count() != 0 or _snapshot_ids(
                    spark, table
                ):
                    raise RuntimeError(f"existing Gold table is not empty: {table}")
        preflight = {
            "gold_build_id": build_id,
            "payload_hashes": {table: result.payload_hashes[table] for table in TABLES},
            "row_counts": {table: result.row_counts[table] for table in TABLES},
            "writes_authorized": parsed.execute_writes,
        }
        if not parsed.execute_writes:
            print(json.dumps(preflight, sort_keys=True))
            return
        if not namespace_exists:
            for statement in _statements():
                spark.sql(statement)
        for table in TABLES:
            before = _snapshot_ids(spark, table)
            frames[table].writeTo(f"travel.gold_v2.{table}").append()
            created = _snapshot_ids(spark, table) - before
            if len(created) != 1:
                raise RuntimeError(f"expected one new snapshot for {table}")
            committed[table] = created.pop()
        spark_verified = {}
        for table in TABLES:
            rows = [
                row.asDict(recursive=True)
                for row in (
                    spark.read.option("snapshot-id", committed[table])
                    .format("iceberg")
                    .load(f"travel.gold_v2.{table}")
                    .collect()
                )
            ]
            actual_hash = payload_hash(rows, GOLD_KEYS[table])
            if (
                len(rows) != result.row_counts[table]
                or actual_hash != result.payload_hashes[table]
                or (
                    table != "dim_place"
                    and any(row["gold_build_id"] != build_id for row in rows)
                )
            ):
                raise RuntimeError(f"Spark snapshot verification failed for {table}")
            spark_verified[table] = {
                "row_count": len(rows),
                "payload_hash": actual_hash,
                "snapshot_id": committed[table],
            }
        database = TrinoDatabase(ApiSettings.from_env())
        trino_verified = {}
        for table in TABLES:
            ownership = (
                "count(*)" if table == "dim_place" else "count_if(gold_build_id = ?)"
            )
            parameters = (
                (committed[table],)
                if table == "dim_place"
                else (build_id, committed[table])
            )
            rows = database.fetch_all(
                f"SELECT count(*) row_count, {ownership} owned_rows "
                f"FROM travel.gold_v2.{table} FOR VERSION AS OF ?",
                parameters,
            )
            if (
                len(rows) != 1
                or int(rows[0]["row_count"]) != result.row_counts[table]
                or int(rows[0]["owned_rows"]) != result.row_counts[table]
            ):
                raise RuntimeError(f"Trino snapshot verification failed for {table}")
            trino_verified[table] = dict(rows[0])
        dashboard = {
            "b2b_overview": database.fetch_all(
                "SELECT place_id, eligible_review_count, positive_review_share, "
                "negative_review_share FROM travel.gold_v2.fact_place_overview "
                "ORDER BY eligible_review_count DESC, place_id LIMIT 5"
            ),
            "b2c_aspects": database.fetch_all(
                "SELECT aspect_code, sum(aspect_review_count) aspect_reviews, "
                "sum(total_mention_count) mentions FROM "
                "travel.gold_v2.fact_place_aspect GROUP BY aspect_code "
                "ORDER BY aspect_reviews DESC, aspect_code"
            ),
        }
        print(
            json.dumps(
                {
                    **preflight,
                    "active": False,
                    "snapshot_ids": committed,
                    "spark": spark_verified,
                    "trino": trino_verified,
                    "dashboard": dashboard,
                    "state": "VERIFIED",
                },
                sort_keys=True,
                default=str,
            )
        )
    except Exception:
        print(
            json.dumps(
                {"snapshot_ids": committed, "state": "PARTIAL", "cleanup": False},
                sort_keys=True,
            )
        )
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
