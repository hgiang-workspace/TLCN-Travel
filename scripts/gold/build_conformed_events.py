"""M3.1 Events candidate, rebuilding M1/M2 from Silver; PLAN by default."""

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

from scripts.gold.build_conformed_m1 import build_id, schema_signature, writer_lock
from scripts.gold.conformed_candidate_store import verification_sql, write_frames
from scripts.gold.plan_conformed_m2 import KEYS as SERVICE_INPUTS
from scripts.gold.plan_conformed_m3 import validate_m2_report, validate_manifest
from travel_intelligence.gold.conformed_contracts import NAMESPACE
from travel_intelligence.gold.conformed_events import (
    MAPPING_PATH,
    build_events,
    read_mapping,
)
from travel_intelligence.gold.conformed_events_contracts import (
    KEYS,
    REFERENCES,
    TABLES,
    VERSION,
)
from travel_intelligence.gold.conformed_m1 import (
    build_candidate,
    fingerprint,
    load_policy,
)
from travel_intelligence.gold.conformed_services import (
    build_services,
    load_service_context,
)


def read_report(root, path):
    target = (root / path).resolve()
    target.relative_to((root / "artifacts").resolve())
    raw = target.read_bytes()
    return json.loads(raw.decode("utf-8-sig")), hashlib.sha256(raw).hexdigest()


def prepare(root, args):
    parent, parent_hash = read_report(root, args.m2_report)
    validate_m2_report(parent)
    m2_inventory, m2_hash = read_report(root, args.m2_inventory)
    inventory, inventory_hash = read_report(root, args.inventory)
    parent_inputs = parent["build_inputs"]
    if m2_hash != parent_inputs["inventory_sha256"]:
        raise ValueError("M2 inventory differs from the acknowledged parent")
    manifest_path = root / "configs/gold/conformed_m3_inputs.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    validate_manifest(manifest)
    if (
        inventory.get("mode") != "INVENTORY"
        or inventory.get("ready_for_m3_builder") is not True
        or inventory.get("m2_release_id") != parent["release_id"]
        or inventory.get("m2_write_report_sha256") != parent_hash
        or inventory.get("inventory_id")
        != fingerprint({k: v for k, v in inventory.items() if k != "inventory_id"})
        or inventory.get("input_manifest_sha256")
        != hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    ):
        raise ValueError("Expected the acknowledged complete M3 inventory")
    for bucket in ("code_sha256", "resource_sha256"):
        for path, expected in parent_inputs[bucket].items():
            if hashlib.sha256((root / path).read_bytes()).hexdigest() != expected:
                raise ValueError(f"Pinned M2 file changed: {path}")
    event = inventory["profiles"]["tourism_event"]
    if (
        event["issues"]
        or event["table"] != "travel.silver_v2.tourism_event"
        or event["snapshot_id"] != manifest["snapshots"]["tourism_event"]
        or event["silver_build_id"] != manifest["source_builds"]["tourism_events"]
        or event["row_count"] != manifest["baseline_rows"]["tourism_event"]
    ):
        raise ValueError("Events inventory pin/baseline differs from manifest")
    resources = {
        **parent_inputs["resource_sha256"],
        **{
            p: hashlib.sha256((root / p).read_bytes()).hexdigest()
            for p in (
                "configs/gold/conformed_m3_inputs.json",
                MAPPING_PATH,
            )
        },
    }
    extra_code = (
        "scripts/gold/build_conformed_events.py",
        "scripts/gold/plan_conformed_m3.py",
        "src/travel_intelligence/gold/conformed_events.py",
        "src/travel_intelligence/gold/conformed_events_contracts.py",
    )
    inputs = {
        **parent_inputs,
        "contract_version": VERSION,
        "parent_m2_release_id": parent["release_id"],
        "m2_write_report_sha256": parent_hash,
        "m3_inventory_sha256": inventory_hash,
        "silver_inputs": {
            **parent_inputs["silver_inputs"],
            "tourism_event": {
                "table": event["table"],
                "snapshot_id": event["snapshot_id"],
                "build_id": event["silver_build_id"],
            },
        },
        "resource_sha256": resources,
        "service_config_sha256": fingerprint(resources),
        "code_sha256": {
            **parent_inputs["code_sha256"],
            **{
                p: hashlib.sha256((root / p).read_bytes()).hexdigest()
                for p in extra_code
            },
        },
        "schemas": {t.name: t.columns_sql for t in TABLES},
        "event_policy": {
            "unresolved_geography": "retain_null_fk",
            "date_precision": "preserve_source_status",
            "occurrence_identity": "silver_event_sk_not_invented_yearly_occurrence",
            "domain_assignment": "null_pending_verified_mapping",
        },
    }
    config, taxonomy, _ = load_policy(root)
    return (
        inputs,
        parent,
        m2_inventory,
        inventory,
        config,
        taxonomy,
        load_service_context(root),
        read_mapping((root / MAPPING_PATH).read_bytes()),
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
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
    inputs, parent, m2_inventory, inventory, config, taxonomy, context, mapping = (
        prepare(root, args)
    )
    release = fingerprint(inputs)
    if args.execute_writes and args.expected_release_id != release:
        raise ValueError("WRITE requires expected release ID from current Events PLAN")
    if not hasattr(time, "tzset"):
        raise RuntimeError("Run this CLI inside the Linux Spark service")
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
            for name in (*SERVICE_INPUTS, "tourism_event"):
                profile = (inventory if name == "tourism_event" else m2_inventory)[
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
                    raise ValueError(
                        f"Pinned Silver schema differs from inventory: {name}"
                    )
                data[name] = [
                    r.asDict(recursive=True) for r in source[name].toLocalIterator()
                ]
                if len(data[name]) != profile["row_count"]:
                    raise ValueError(
                        f"Pinned Silver count differs from inventory: {name}"
                    )
            events = data.pop("tourism_event")
            base, report = build_services(
                base, data, context=context, build_inputs=inputs
            )
            if report["table_counts"] != parent["table_counts"]:
                raise ValueError("Rebuilt M2 baseline differs before adding Events")
            rows, event_report = build_events(
                base, events, build_inputs=inputs, mapping=mapping
            )
            report.update(event_report)
            event_profile = inventory["profiles"]["tourism_event"]
            if (
                report["events"]["occurrence_rows"] != event_profile["row_count"]
                or report["events"]["date_precision_counts"]
                != event_profile["date_precision_counts"]
                or report["events"]["old_serving_mapped_only_rows"]
                != inventory["relations"]["mapped_event_count"]
            ):
                raise ValueError("Events reconciliation differs from inventory")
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
                raise ValueError("Events input/config/code changed during build")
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
                social_migration_performed=False,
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
