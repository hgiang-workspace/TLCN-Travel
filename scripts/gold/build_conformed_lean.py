"""Rebuild an isolated lean B2B v2 from the same pinned Silver, PLAN by default."""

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
from scripts.gold.build_conformed_m1 import build_id, schema_signature, writer_lock
from scripts.gold.build_conformed_social import prepare as prepare_videos
from scripts.gold.conformed_candidate_store import verification_sql
from scripts.gold.conformed_lean_store import write_lean_frames
from scripts.gold.plan_conformed_m2 import KEYS as SERVICE_INPUTS
from scripts.gold.plan_conformed_m2 import valid_snapshot
from travel_intelligence.gold.conformed_events import build_events
from travel_intelligence.gold.conformed_lean import project_lean
from travel_intelligence.gold.conformed_lean_contracts import (
    KEYS,
    NAMESPACE,
    REFERENCES,
    TABLES,
    VERSION,
)
from travel_intelligence.gold.conformed_m1 import build_candidate, fingerprint
from travel_intelligence.gold.conformed_services import build_services
from travel_intelligence.gold.conformed_social import build_social
from travel_intelligence.gold.conformed_social_contracts import KEYS as V1_KEYS


def prepare(root, args):
    (
        previous,
        _,
        m2_parent,
        m2_inventory,
        inventory,
        config,
        taxonomy,
        context,
        mapping,
    ) = prepare_videos(root, args)
    parent, parent_hash = read_report(root, args.videos_report)
    if (
        parent.get("mode") != "WRITE"
        or parent.get("namespace") != "travel.gold_candidate_conformed_v1"
        or parent.get("build_inputs") != previous
        or parent.get("release_id") != fingerprint(previous)
        or set(parent.get("table_counts", {})) != set(V1_KEYS)
        or set(parent.get("table_snapshots", {})) != set(V1_KEYS)
    ):
        raise ValueError(
            "Expected the acknowledged Videos WRITE matching current v1 inputs"
        )
    for name, pin in parent["table_snapshots"].items():
        if (
            pin.get("table") != f"travel.gold_candidate_conformed_v1.{name}"
            or not valid_snapshot(pin.get("snapshot_id"))
            or pin.get("spark_snapshot_verified") is not True
            or type(pin.get("row_count")) is not int
            or pin["row_count"] < 0
            or pin["row_count"] != parent["table_counts"][name]
        ):
            raise ValueError(f"Invalid v1 parent acknowledgement: {name}")
    code = (
        "scripts/gold/build_conformed_lean.py",
        "scripts/gold/conformed_lean_store.py",
        "src/travel_intelligence/gold/conformed_lean.py",
        "src/travel_intelligence/gold/conformed_lean_contracts.py",
    )
    inputs = {
        **previous,
        "contract_version": VERSION,
        "namespace": NAMESPACE,
        "parent_videos_release_id": parent["release_id"],
        "parent_videos_write_sha256": parent_hash,
        "schemas": {t.name: t.columns_sql for t in TABLES},
        "code_sha256": {
            **previous["code_sha256"],
            **{p: hashlib.sha256((root / p).read_bytes()).hexdigest() for p in code},
        },
        "lean_policy": {
            "single_calendar": "dim_date",
            "period_start_date_sk": "YYYYMM01",
            "monthly_grain": "preserved_not_daily_event",
            "unused_entity_domain_dimensions": "omit_only_when_no_assignments",
            "transport_mode": "inline_transport_type",
            "target_namespace": NAMESPACE,
            "product_cutover": False,
        },
    }
    inputs["service_config_sha256"] = fingerprint(
        {"base": previous["service_config_sha256"], "lean": inputs["lean_policy"]}
    )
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
        raise ValueError("WRITE requires expected release ID from current lean v2 PLAN")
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
            for name in (*SERVICE_INPUTS, "tourism_event", "tiktok_video"):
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
            rows, lean_report = project_lean(full, build_inputs=inputs)
            report.update(lean_report)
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
                    raise ValueError(f"Lean fields differ from contract: {table.name}")
                frame = spark.createDataFrame(rows[table.name], schema).cache()
                frames[table.name] = frame
                if frame.count() != len(rows[table.name]):
                    raise ValueError(f"Lean Spark count differs: {table.name}")
                target = table.qualified_name(NAMESPACE)
                if spark.catalog.tableExists(target) and schema_signature(
                    spark.table(target).schema
                ) != schema_signature(schema):
                    raise ValueError(f"Existing lean schema differs: {target}")
            if prepare(root, args)[0] != inputs:
                raise ValueError("Lean code/config/inputs changed during build")
            pins = (
                write_lean_frames(spark, frames, expected, release, TABLES, KEYS)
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
                comment_migration_performed=False,
                v1_tables_modified=False,
            )
            if pins:
                counts, fks = verification_sql(pins, release, TABLES, KEYS, REFERENCES)
                report.update(
                    trino_count_verification_sql=counts, trino_fk_verification_sql=fks
                )
            print(json.dumps(report, ensure_ascii=True, indent=2, allow_nan=False))
        finally:
            for frame in frames.values():
                frame.unpersist()
            spark.stop()


if __name__ == "__main__":
    main()
