"""Rebuild business-process Gold including event context and comment occurrences."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from scripts.gold.build_conformed_events import read_report
from scripts.gold.build_conformed_lean import prepare as prepare_lean
from scripts.gold.build_conformed_m1 import build_id, schema_signature, writer_lock
from scripts.gold.conformed_candidate_store import verification_sql
from scripts.gold.conformed_compact_store import write_compact_frames
from scripts.gold.plan_conformed_m2 import KEYS as SERVICE_INPUTS
from scripts.gold.plan_conformed_m2 import valid_snapshot
from travel_intelligence.gold.conformed_business_queries import (
    business_queries,
    query_verification_sql,
)
from travel_intelligence.gold.conformed_compact import project_compact
from travel_intelligence.gold.conformed_compact_contracts import (
    KEYS,
    NAMESPACE,
    REFERENCES,
    TABLES,
    VERSION,
)
from travel_intelligence.gold.conformed_events import build_events
from travel_intelligence.gold.conformed_lean import project_lean
from travel_intelligence.gold.conformed_lean_contracts import KEYS as V2_KEYS
from travel_intelligence.gold.conformed_m1 import build_candidate, fingerprint
from travel_intelligence.gold.conformed_services import build_services
from travel_intelligence.gold.conformed_social import build_social


def prepare(root, args):
    (
        previous,
        parent,
        m2_parent,
        m2_inventory,
        inventory,
        config,
        taxonomy,
        context,
        mapping,
    ) = prepare_lean(root, args)
    acknowledged, acknowledged_hash = read_report(root, args.lean_report)
    if (
        acknowledged.get("mode") != "WRITE"
        or acknowledged.get("namespace") != "travel.gold_candidate_conformed_v2"
        or acknowledged.get("build_inputs") != previous
        or acknowledged.get("release_id") != fingerprint(previous)
        or set(acknowledged.get("table_counts", {})) != set(V2_KEYS)
        or set(acknowledged.get("table_snapshots", {})) != set(V2_KEYS)
    ):
        raise ValueError(
            "Expected acknowledged lean v2 WRITE matching current frozen inputs"
        )
    for name, pin in acknowledged["table_snapshots"].items():
        if (
            pin.get("table") != f"travel.gold_candidate_conformed_v2.{name}"
            or not valid_snapshot(pin.get("snapshot_id"))
            or pin.get("spark_snapshot_verified") is not True
            or type(pin.get("row_count")) is not int
            or pin["row_count"] != acknowledged["table_counts"][name]
        ):
            raise ValueError(f"Invalid v2 parent acknowledgement: {name}")
    comment_profile = inventory["profiles"]["tiktok_comment"]
    manifest = json.loads(
        (root / "configs/gold/conformed_m3_inputs.json").read_text(encoding="utf-8-sig")
    )
    if (
        comment_profile["issues"]
        or comment_profile["table"] != "travel.silver_v2.tiktok_comment"
        or comment_profile["snapshot_id"] != manifest["snapshots"]["tiktok_comment"]
        or comment_profile["silver_build_id"] != manifest["source_builds"]["tiktok"]
        or comment_profile["row_count"] != manifest["baseline_rows"]["tiktok_comment"]
    ):
        raise ValueError("Comment inventory does not match acknowledged M3 pins")
    code = (
        "scripts/gold/build_conformed_compact.py",
        "scripts/gold/conformed_compact_store.py",
        "src/travel_intelligence/gold/conformed_compact.py",
        "src/travel_intelligence/gold/conformed_compact_contracts.py",
        "src/travel_intelligence/gold/conformed_business_queries.py",
    )
    policy = {
        "omitted_tables": [
            "dim_trends_request",
            "dim_weather_point",
            "fact_event_occurrence",
        ],
        "event_context": "dim_event_grain_source_occurrence_count_distinct",
        "fact_design_basis": "business_process_and_grain_not_chart",
        "comments": "one_deduplicated_source_occurrence_no_invented_posted_time",
        "weather_point_attributes": "inline_fact_weather_monthly_preserve_nulls",
        "trends_request_attributes": (
            "inline_fact_search_interest_monthly_preserve_context"
        ),
        "monthly_grain": "preserved",
        "existing_source_and_source_place": "retained_without_entity_merge",
        "product_cutover": False,
    }
    inputs = {
        **previous,
        "contract_version": VERSION,
        "namespace": NAMESPACE,
        "parent_lean_release_id": acknowledged["release_id"],
        "parent_lean_write_sha256": acknowledged_hash,
        "parent_lean_table_counts": acknowledged["table_counts"],
        "schemas": {t.name: t.columns_sql for t in TABLES},
        "silver_inputs": {
            **previous["silver_inputs"],
            "tiktok_comment": {
                "table": comment_profile["table"],
                "snapshot_id": comment_profile["snapshot_id"],
                "build_id": comment_profile["silver_build_id"],
            },
        },
        "compact_policy": policy,
        "code_sha256": {
            **previous["code_sha256"],
            **{p: hashlib.sha256((root / p).read_bytes()).hexdigest() for p in code},
        },
        "service_config_sha256": fingerprint(
            {"base": previous["service_config_sha256"], "compact": policy}
        ),
    }
    return (
        inputs,
        parent,
        m2_parent,
        m2_inventory,
        inventory,
        config,
        taxonomy,
        context,
        mapping,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lean-report", default="artifacts/gold-b2b-v2-write.json")
    parser.add_argument(
        "--videos-report", default="artifacts/gold-conformed-videos-write.json"
    )
    parser.add_argument(
        "--events-report", default="artifacts/gold-conformed-events-write.json"
    )
    parser.add_argument("--m2-report", default="artifacts/gold-conformed-m2-write.json")
    parser.add_argument(
        "--m2-inventory", default="artifacts/gold-conformed-m2-inventory.json"
    )
    parser.add_argument(
        "--inventory", default="artifacts/gold-conformed-m3-inventory.json"
    )
    parser.add_argument("--expected-release-id", type=build_id)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args(argv)
    root = Path(__file__).resolve().parents[2]
    (
        inputs,
        parent,
        m2_parent,
        m2_inventory,
        inventory,
        config,
        taxonomy,
        context,
        mapping,
    ) = prepare(root, args)
    release = fingerprint(inputs)
    if args.execute_writes and args.expected_release_id != release:
        raise ValueError(
            "WRITE requires expected release ID from current compact v3 PLAN"
        )
    if not hasattr(time, "tzset"):
        raise RuntimeError("Run inside the Linux Spark service")
    os.environ["TZ"] = "UTC"
    time.tzset()

    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType

    from scripts.smoke.spark_iceberg_smoke import build_spark

    frames = {}
    with writer_lock(Path(tempfile.gettempdir()), args.execute_writes):
        spark = build_spark()
        try:
            spark.conf.set("spark.sql.session.timeZone", "UTC")
            source = {
                name: spark.read.option("snapshot-id", pin["snapshot_id"])
                .table(pin["table"])
                .where(F.col("silver_build_id") == pin["build_id"])
                for name, pin in inputs["silver_inputs"].items()
            }
            full, _ = build_candidate(
                (r.asDict(recursive=True) for r in source["weather"].toLocalIterator()),
                (r.asDict(recursive=True) for r in source["trends"].toLocalIterator()),
                config=config,
                taxonomy=taxonomy,
                build_inputs=inputs,
                gold_run_id="gold_run:" + uuid.uuid4().hex,
                built_at=datetime.now(timezone.utc),
            )
            data = {}
            for name in (
                *SERVICE_INPUTS,
                "tourism_event",
                "tiktok_video",
                "tiktok_comment",
            ):
                profile = (m2_inventory if name in SERVICE_INPUTS else inventory)[
                    "profiles"
                ][name]
                schema = [
                    {
                        "name": f.name,
                        "type": f.dataType.simpleString(),
                        "nullable": f.nullable,
                    }
                    for f in source[name].schema
                ]
                if schema != profile["schema"]:
                    raise ValueError(f"Silver schema differs: {name}")
                data[name] = [
                    r.asDict(recursive=True) for r in source[name].toLocalIterator()
                ]
                if len(data[name]) != profile["row_count"]:
                    raise ValueError(f"Silver count differs: {name}")
            events, videos = data.pop("tourism_event"), data.pop("tiktok_video")
            comments = data.pop("tiktok_comment")
            full, report = build_services(
                full, data, context=context, build_inputs=inputs
            )
            if report["table_counts"] != m2_parent["table_counts"]:
                raise ValueError("Rebuilt M2 baseline differs")
            full, event_report = build_events(
                full, events, build_inputs=inputs, mapping=mapping
            )
            report.update(event_report)
            full, video_report = build_social(
                full,
                videos,
                build_inputs=inputs,
                province_rules=context["province_rules"],
            )
            report.update(video_report)
            if report["table_counts"] != parent["table_counts"]:
                raise ValueError("Rebuilt v1 baseline differs before lean projection")
            lean, lean_report = project_lean(full, build_inputs=inputs)
            if lean_report["table_counts"] != inputs["parent_lean_table_counts"]:
                raise ValueError(
                    "Rebuilt v2 baseline counts differ before compact projection"
                )
            rows, compact_report = project_compact(
                lean, release=release, comments=comments, video_rows=videos
            )
            report.update(lean_report)
            report.update(compact_report)
            expected = {}
            for table in TABLES:
                parsed = (
                    spark._jsparkSession.sessionState()
                    .sqlParser()
                    .parseTableSchema(table.columns_sql)
                )
                schema = StructType.fromJson(json.loads(parsed.json()))
                expected[table.name] = schema
                if any(
                    set(row) != set(schema.fieldNames()) for row in rows[table.name]
                ):
                    raise ValueError(
                        f"Compact fields differ from contract: {table.name}"
                    )
                frame = spark.createDataFrame(rows[table.name], schema).cache()
                frames[table.name] = frame
                if frame.count() != len(rows[table.name]):
                    raise ValueError(f"Compact Spark count differs: {table.name}")
                target = table.qualified_name(NAMESPACE)
                if spark.catalog.tableExists(target) and schema_signature(
                    spark.table(target).schema
                ) != schema_signature(schema):
                    raise ValueError(f"Existing compact schema differs: {target}")
            if prepare(root, args)[0] != inputs:
                raise ValueError("Compact code/config/inputs changed during build")
            pins = (
                write_compact_frames(spark, frames, expected, release, TABLES, KEYS)
                if args.execute_writes
                else {}
            )
            report.update(
                mode="WRITE" if args.execute_writes else "PLAN",
                namespace=f"travel.{NAMESPACE}",
                build_inputs=inputs,
                spark_schema_verified=True,
                logical_keys_verified=True,
                table_snapshots=pins,
                trino_verified=False,
                product_release_published=False,
                api_cutover_performed=False,
                qdrant_modified=False,
                comment_migration_performed=args.execute_writes,
                v1_tables_modified=False,
                v2_tables_modified=False,
            )
            if pins:
                counts, fks = verification_sql(pins, release, TABLES, KEYS, REFERENCES)
                report.update(
                    trino_count_verification_sql=counts,
                    trino_fk_verification_sql=fks,
                    analytical_queries=business_queries(pins, release),
                    trino_query_verification_sql=query_verification_sql(pins, release),
                )
            print(json.dumps(report, ensure_ascii=True, indent=2, allow_nan=False))
        finally:
            for frame in frames.values():
                frame.unpersist()
            spark.stop()


if __name__ == "__main__":
    main()
