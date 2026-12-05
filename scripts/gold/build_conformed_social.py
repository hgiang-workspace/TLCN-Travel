"""M3.2 atomic video candidate; source-pinned rebuild, default read-only PLAN."""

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

from scripts.gold.build_conformed_events import prepare as prepare_events
from scripts.gold.build_conformed_events import read_report
from scripts.gold.build_conformed_m1 import build_id, schema_signature, writer_lock
from scripts.gold.conformed_candidate_store import verification_sql, write_frames
from scripts.gold.plan_conformed_m2 import KEYS as SERVICE_INPUTS
from scripts.gold.plan_conformed_m2 import valid_snapshot
from travel_intelligence.gold.conformed_contracts import NAMESPACE
from travel_intelligence.gold.conformed_events import build_events
from travel_intelligence.gold.conformed_events_contracts import KEYS as EVENT_KEYS
from travel_intelligence.gold.conformed_m1 import build_candidate, fingerprint
from travel_intelligence.gold.conformed_services import build_services
from travel_intelligence.gold.conformed_social import PROVINCE_ROLE, build_social
from travel_intelligence.gold.conformed_social_contracts import (
    KEYS,
    REFERENCES,
    TABLES,
    VERSION,
)


def prepare(root, args):
    (
        event_inputs,
        m2_parent,
        m2_inventory,
        inventory,
        config,
        taxonomy,
        context,
        mapping,
    ) = prepare_events(root, args)
    parent, parent_hash = read_report(root, args.events_report)
    if (
        parent.get("mode") != "WRITE"
        or parent.get("namespace") != f"travel.{NAMESPACE}"
        or parent.get("build_inputs") != event_inputs
        or parent.get("release_id") != fingerprint(event_inputs)
        or set(parent.get("table_snapshots", {})) != set(EVENT_KEYS)
        or set(parent.get("table_counts", {})) != set(EVENT_KEYS)
    ):
        raise ValueError(
            "Expected the acknowledged Events WRITE matching current inputs"
        )
    for name, pin in parent["table_snapshots"].items():
        if (
            pin.get("table") != f"travel.{NAMESPACE}.{name}"
            or not valid_snapshot(pin.get("snapshot_id"))
            or pin.get("spark_snapshot_verified") is not True
            or type(pin.get("row_count")) is not int
            or pin["row_count"] < 0
            or pin["row_count"] != parent["table_counts"][name]
        ):
            raise ValueError(f"Invalid Events parent acknowledgement: {name}")
    profile = inventory["profiles"]["tiktok_video"]
    if profile["issues"] or profile["table"] != "travel.silver_v2.tiktok_video":
        raise ValueError("Video inventory did not pass")
    manifest = json.loads(
        (root / "configs/gold/conformed_m3_inputs.json").read_text(encoding="utf-8")
    )
    if (
        profile["snapshot_id"] != manifest["snapshots"]["tiktok_video"]
        or profile["silver_build_id"] != manifest["source_builds"]["tiktok"]
        or profile["row_count"] != manifest["baseline_rows"]["tiktok_video"]
    ):
        raise ValueError("Video inventory pin/build/baseline differs from manifest")
    extra_code = (
        "scripts/gold/build_conformed_social.py",
        "src/travel_intelligence/gold/conformed_social.py",
        "src/travel_intelligence/gold/conformed_social_contracts.py",
    )
    inputs = {
        **event_inputs,
        "contract_version": VERSION,
        "parent_events_release_id": parent["release_id"],
        "parent_events_write_report_sha256": parent_hash,
        "silver_inputs": {
            **event_inputs["silver_inputs"],
            "tiktok_video": {
                "table": profile["table"],
                "snapshot_id": profile["snapshot_id"],
                "build_id": profile["silver_build_id"],
            },
        },
        "code_sha256": {
            **event_inputs["code_sha256"],
            **{
                p: hashlib.sha256((root / p).read_bytes()).hexdigest()
                for p in extra_code
            },
        },
        "schemas": {t.name: t.columns_sql for t in TABLES},
        "video_policy": {
            "keyword_normalization": "NFC-v1_literal_query_same_as_M1",
            "source_keyword_id": "preserved_on_bridge",
            "geography_role": PROVINCE_ROLE,
            "posted_time": "raw_not_parsed",
            "observation_policy": "all_atomic_latest_by_time_then_id_no_counter_sum",
            "counter_completeness": "likes_reported_comments_shares_views_optional",
            "source_record_identity": (
                "hash_reviewed_bronze_batch_row_id_not_native_observation"
            ),
            "expected_keyword_links": 3148,
            "link_count_basis": "B2B_TikTok_Silver_Contract_and_reviewed_Gold_release",
            "comment_migration": False,
        },
    }
    inputs["service_config_sha256"] = fingerprint(
        {
            "base_services": event_inputs["service_config_sha256"],
            "videos": inputs["video_policy"],
        }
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
        raise ValueError("WRITE requires expected release ID from current Videos PLAN")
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
            base, _ = build_candidate(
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
                    raise ValueError(f"Silver schema changed from inventory: {name}")
                data[name] = [
                    r.asDict(recursive=True) for r in source[name].toLocalIterator()
                ]
                if len(data[name]) != profile["row_count"]:
                    raise ValueError(f"Silver count changed from inventory: {name}")
            events, videos = data.pop("tourism_event"), data.pop("tiktok_video")
            base, report = build_services(
                base, data, context=context, build_inputs=inputs
            )
            if report["table_counts"] != m2_parent["table_counts"]:
                raise ValueError("Rebuilt M2 baseline differs")
            base, event_report = build_events(
                base, events, build_inputs=inputs, mapping=mapping
            )
            report.update(event_report)
            if report["table_counts"] != parent["table_counts"]:
                raise ValueError("Rebuilt Events baseline differs before adding videos")
            rows, video_report = build_social(
                base,
                videos,
                build_inputs=inputs,
                province_rules=context["province_rules"],
            )
            report.update(video_report)
            profile = inventory["profiles"]["tiktok_video"]
            if (
                report["videos"]["video_count"] != profile["row_count"]
                or report["videos"]["observation_count"] != profile["observation_count"]
                or report["videos"]["source_keyword_mapping_rows"]
                != inputs["video_policy"]["expected_keyword_links"]
                or report["videos"]["keyword_bridge_rows"]
                != report["videos"]["source_keyword_mapping_rows"]
                or report["videos"]["latest_video_count"] != profile["row_count"]
                or report["videos"]["source_relevance_counts_diagnostic_only"]
                != profile["relevance_status_counts"]
            ):
                raise ValueError("Video/observation/membership reconciliation differs")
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
                        f"Mapped fields differ from contract: {table.name}"
                    )
                frame = spark.createDataFrame(rows[table.name], schema).cache()
                frames[table.name] = frame
                if frame.count() != len(rows[table.name]):
                    raise ValueError(f"Spark materialization mismatch: {table.name}")
                target = table.qualified_name(NAMESPACE)
                if spark.catalog.tableExists(target) and schema_signature(
                    spark.table(target).schema
                ) != schema_signature(schema):
                    raise ValueError(f"Existing candidate schema differs: {target}")
            if prepare(root, args)[0] != inputs:
                raise ValueError("Video inputs/config/code changed during build")
            pins = (
                write_frames(spark, frames, expected, release, TABLES, KEYS)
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
                api_cutover_performed=False,
                qdrant_modified=False,
                social_video_candidate_built=True,
                social_serving_cutover_performed=False,
                comment_migration_performed=False,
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
