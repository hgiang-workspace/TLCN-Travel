#!/usr/bin/env python3
"""Disposable Spark/Iceberg smoke; execute/cleanup require explicit opt-in."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from travel_intelligence.silver.candidate_writer import (
    CandidateWriteError,
    SparkIcebergCandidateAdapter,
)
from travel_intelligence.silver.tripadvisor_v2 import KEYS, table_payload_hash

NAMESPACE_PATTERN = re.compile(r"phase3c_[0-9a-f]{12}")
WRITE_TOKEN = "I_UNDERSTAND_DISPOSABLE_WRITES"


def _namespace(value: str) -> str:
    if NAMESPACE_PATTERN.fullmatch(value) is None:
        raise ValueError("namespace must match phase3c_[0-9a-f]{12}")
    return value


def _authorize() -> None:
    if os.getenv("PHASE3C_ALLOW_DISPOSABLE_WRITES") != WRITE_TOKEN:
        raise PermissionError("disposable writes are not explicitly authorized")


def _snapshots(spark: Any, table: str) -> list[dict[str, Any]]:
    return [
        row.asDict(recursive=True)
        for row in spark.sql(
            f"SELECT snapshot_id, parent_id, operation, summary "
            f"FROM {table}.snapshots ORDER BY committed_at"
        ).collect()
    ]


def _table_exists(spark: Any, qualified: str) -> bool:
    namespace, table = qualified.rsplit(".", 1)
    return table in {
        row.tableName for row in spark.sql(f"SHOW TABLES IN {namespace}").collect()
    }


def inspect(spark: Any, args: argparse.Namespace) -> dict[str, Any]:
    result: dict[str, Any] = {
        "spark_version": spark.version,
        "spark_timezone": spark.conf.get("spark.sql.session.timeZone"),
        "catalog_class": spark.conf.get("spark.sql.catalog.travel"),
        "catalog_type": spark.conf.get("spark.sql.catalog.travel.type"),
        "catalog_uri_scheme": spark.conf.get("spark.sql.catalog.travel.uri").split(
            ":", 1
        )[0],
        "warehouse": spark.conf.get("spark.sql.catalog.travel.warehouse"),
        "file_io": spark.conf.get("spark.sql.catalog.travel.io-impl"),
    }
    if args.existing_table:
        result["existing_table"] = args.existing_table
        result["snapshots"] = _snapshots(spark, args.existing_table)
        if args.snapshot_id is not None:
            frame = (
                spark.read.option("snapshot-id", args.snapshot_id)
                .format("iceberg")
                .load(args.existing_table)
            )
            result["pinned_snapshot_id"] = args.snapshot_id
            result["pinned_row_count"] = frame.count()
    return result


def _create_tables(spark: Any, namespace: str) -> tuple[str, str]:
    nonempty = f"travel.{namespace}.source_record"
    empty = f"travel.{namespace}.data_quality_issue"
    spark.sql(f"CREATE NAMESPACE travel.{namespace}")
    spark.sql(
        f"""CREATE TABLE {nonempty} (
          source_record_sk STRING NOT NULL, source_id STRING NOT NULL,
          batch_id STRING NOT NULL, source_row_index BIGINT NOT NULL,
          bronze_object_uri STRING NOT NULL, bronze_object_sha256 STRING NOT NULL,
          payload_hash STRING NOT NULL, source_record_id STRING, source_uri STRING,
          ingested_at_utc TIMESTAMP NOT NULL, quality_status STRING NOT NULL,
          silver_build_id STRING NOT NULL
        ) USING iceberg TBLPROPERTIES ('format-version'='2')"""
    )
    spark.sql(
        f"""CREATE TABLE {empty} (
          quality_issue_sk STRING NOT NULL, source_record_sk STRING, review_sk STRING,
          validation_stage STRING NOT NULL, reason_code STRING NOT NULL,
          severity STRING NOT NULL, evidence_id STRING,
          silver_build_id STRING NOT NULL
        ) USING iceberg TBLPROPERTIES ('format-version'='2')"""
    )
    return nonempty, empty


def execute(spark: Any, args: argparse.Namespace) -> dict[str, Any]:
    _authorize()
    namespace = _namespace(args.namespace)
    if namespace in {
        row.namespace for row in spark.sql("SHOW NAMESPACES IN travel").collect()
    }:
        raise RuntimeError("disposable namespace already exists; refuse to reuse it")
    nonempty, empty = _create_tables(spark, namespace)
    build_id = args.build_id
    row = {
        "source_record_sk": "phase3c-source-1",
        "source_id": "tripadvisor",
        "batch_id": "phase3c-batch-1",
        "source_row_index": 0,
        "bronze_object_uri": "s3://disposable/phase3c.parquet",
        "bronze_object_sha256": "sha256:" + "a" * 64,
        "payload_hash": "sha256:" + "b" * 64,
        "source_record_id": "phase3c-record-1",
        "source_uri": "https://example.invalid/phase3c",
        "ingested_at_utc": datetime(2026, 11, 3, tzinfo=timezone.utc),
        "quality_status": "accepted",
        "silver_build_id": build_id,
    }
    adapter = SparkIcebergCandidateAdapter(spark, namespace=f"travel.{namespace}")
    nonempty_snapshot = adapter.commit_table("source_record", [row], build_id=build_id)
    payload_hash = table_payload_hash([row], KEYS["source_record"])
    nonempty_verified = adapter.verify_snapshot(
        "source_record",
        nonempty_snapshot,
        build_id=build_id,
        row_count=1,
        payload_hash=payload_hash,
    )
    initial_empty_snapshots = _snapshots(spark, empty)
    empty_frame = spark.createDataFrame([], schema=spark.table(empty).schema)
    empty_frame.writeTo(empty).append()
    after_spark_empty_append = _snapshots(spark, empty)
    java_empty_append_error = None
    if len(after_spark_empty_append) == len(initial_empty_snapshots):
        try:
            iceberg_table = (
                spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
                    spark._jsparkSession, empty
                )
            )
            iceberg_table.newAppend().set("phase3c.build-id", build_id).commit()
        except Exception as exc:
            java_empty_append_error = type(exc).__name__ + ": " + str(exc)
    adapter_empty_result = None
    adapter_empty_snapshot = None
    adapter_empty_verified = None
    try:
        adapter_empty_snapshot = adapter.commit_table(
            "data_quality_issue", [], build_id=build_id
        )
        adapter_empty_verified = adapter.verify_snapshot(
            "data_quality_issue",
            adapter_empty_snapshot,
            build_id=build_id,
            row_count=0,
            payload_hash=table_payload_hash([], KEYS["data_quality_issue"]),
        )
    except CandidateWriteError as exc:
        adapter_empty_result = str(exc)
    final_empty_snapshots = _snapshots(spark, empty)
    return {
        "namespace": namespace,
        "nonempty_table": nonempty,
        "empty_table": empty,
        "build_id": build_id,
        "nonempty_snapshot_id": nonempty_snapshot,
        "nonempty_verified_by_adapter": nonempty_verified,
        "empty_initial_snapshots": initial_empty_snapshots,
        "empty_after_spark_append": after_spark_empty_append,
        "empty_final_snapshots": final_empty_snapshots,
        "java_empty_append_error": java_empty_append_error,
        "adapter_empty_result": adapter_empty_result,
        "adapter_empty_snapshot_id": adapter_empty_snapshot,
        "adapter_empty_verified": adapter_empty_verified,
    }


def cleanup(spark: Any, args: argparse.Namespace) -> dict[str, Any]:
    _authorize()
    namespace = _namespace(args.namespace)
    qualified = f"travel.{namespace}"
    targets = [f"{qualified}.source_record", f"{qualified}.data_quality_issue"]
    for table in targets:
        if _table_exists(spark, table):
            spark.sql(f"DROP TABLE {table}")
    spark.sql(f"DROP NAMESPACE IF EXISTS {qualified}")
    return {"namespace": namespace, "dropped_tables": targets, "cleanup": "complete"}


def main() -> None:
    from scripts.smoke.spark_iceberg_smoke import build_spark

    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("inspect", "execute", "cleanup"))
    parser.add_argument("--namespace")
    parser.add_argument("--existing-table")
    parser.add_argument("--snapshot-id", type=int)
    parser.add_argument("--build-id", default="sha256:" + "c" * 64)
    args = parser.parse_args()
    if args.action in {"execute", "cleanup"} and not args.namespace:
        parser.error("--namespace is required for execute/cleanup")
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        report = globals()[args.action](spark, args)
        print(json.dumps(report, ensure_ascii=False, sort_keys=True, default=str))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
