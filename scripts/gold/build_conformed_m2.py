"""Build a NEW shared M1+M2 candidate from fourteen pinned Silver tables."""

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

from scripts.gold.build_conformed_m1 import (
    PINNED_FILES as M1_FILES,
)
from scripts.gold.build_conformed_m1 import (
    build_id,
    schema_signature,
    writer_lock,
)
from scripts.gold.conformed_candidate_store import verification_sql, write_frames
from scripts.gold.plan_conformed_m2 import (
    KEYS as INPUT_KEYS,
)
from scripts.gold.plan_conformed_m2 import (
    source_for,
    validate_m1_report,
    validate_manifest,
)
from travel_intelligence.gold.conformed_contracts import NAMESPACE
from travel_intelligence.gold.conformed_m1 import (
    build_candidate,
    fingerprint,
    load_policy,
)
from travel_intelligence.gold.conformed_services import (
    build_services,
    load_service_context,
)
from travel_intelligence.gold.conformed_services_contracts import (
    KEYS,
    REFERENCES,
    TABLES,
    VERSION,
)

RESOURCES = (
    "configs/gold/conformed_m1.json",
    "configs/gold/conformed_m2_inputs.json",
    "configs/gold/conformed_m2_policy.json",
    "configs/geography/province_aliases.yaml",
    "configs/geography/foody_province_63.csv",
    "artifacts/geography/vietnam-adm1-hdx-2020.geojson",
    "artifacts/geography/vietnam-adm1-hdx-2020-crosswalk.csv",
)
CODE = (
    *M1_FILES,
    "scripts/gold/build_conformed_m2.py",
    "scripts/gold/conformed_candidate_store.py",
    "scripts/gold/plan_conformed_m2.py",
    "src/travel_intelligence/gold/conformed_services.py",
    "src/travel_intelligence/gold/conformed_services_contracts.py",
    "src/travel_intelligence/gold/foody_map.py",
)


def read_inventory(root, path):
    path = (root / path).resolve()
    path.relative_to((root / "artifacts").resolve())
    raw = path.read_bytes()
    inventory = json.loads(raw.decode("utf-8-sig"))
    payload = {k: v for k, v in inventory.items() if k != "inventory_id"}
    if (
        inventory.get("mode") != "INVENTORY"
        or inventory.get("ready_for_m2_builder") is not True
        or inventory.get("source_table_count") != len(INPUT_KEYS)
        or set(inventory.get("profiles", {})) != set(INPUT_KEYS)
        or fingerprint(payload) != inventory.get("inventory_id")
        or any(p["issues"] for p in inventory["profiles"].values())
    ):
        raise ValueError("Expected a complete successful M2 inventory report")
    return inventory, hashlib.sha256(raw).hexdigest()


def prepare(root, args):
    inventory, inventory_hash = read_inventory(root, args.inventory)
    report_path = (root / args.m1_report).resolve()
    report_path.relative_to((root / "artifacts").resolve())
    m1 = json.loads(report_path.read_text(encoding="utf-8-sig"))
    validate_m1_report(m1)
    manifest = json.loads(
        (root / "configs/gold/conformed_m2_inputs.json").read_text(encoding="utf-8")
    )
    validate_manifest(manifest)
    if inventory["m1_release_id"] != m1["release_id"]:
        raise ValueError("Inventory and M1 report refer to different releases")
    if (
        inventory["input_manifest_sha256"]
        != hashlib.sha256((root / RESOURCES[1]).read_bytes()).hexdigest()
    ):
        raise ValueError("M2 manifest changed after inventory")
    pins = {
        name: dict(pin) for name, pin in m1["build_inputs"]["silver_inputs"].items()
    }
    for name, profile in inventory["profiles"].items():
        pins[name] = {
            "table": profile["table"],
            "snapshot_id": profile["snapshot_id"],
            "build_id": profile["silver_build_id"],
        }
        if (
            profile["table"] != f"travel.silver_v2.{name}"
            or profile["snapshot_id"] != manifest["snapshots"][name]
        ):
            raise ValueError("Inventory input pin differs from M2 manifest")
        if profile["silver_build_id"] != manifest["source_builds"][source_for(name)]:
            raise ValueError("Inventory build ownership differs from M2 manifest")
        if profile["row_count"] != manifest["baseline_rows"][name]:
            raise ValueError("Inventory baseline differs from M2 manifest")
    m1_config, taxonomy, _ = load_policy(root)
    context = load_service_context(root)
    if (
        context["policy"].get("transport_contract_decision")
        != "approved_raw_fact_fields"
    ):
        raise ValueError(
            "M2 requires the approved raw requested-origin/destination policy"
        )
    transport_contract = next(
        t for t in TABLES if t.name == "fact_transport_offer_snapshot"
    )
    if any(
        f"{field} STRING" not in transport_contract.columns_sql
        for field in ("requested_origin_raw", "requested_destination_raw")
    ):
        raise ValueError("Approved raw route fields are absent from the contract")
    resources = {
        p: hashlib.sha256((root / p).read_bytes()).hexdigest() for p in RESOURCES
    }
    inputs = {
        "contract_version": VERSION,
        "namespace": NAMESPACE,
        "parent_m1_release_id": m1["release_id"],
        "inventory_sha256": inventory_hash,
        "silver_inputs": pins,
        "resource_sha256": resources,
        "service_config_sha256": fingerprint(resources),
        "code_sha256": {
            p: hashlib.sha256((root / p).read_bytes()).hexdigest() for p in CODE
        },
        "schemas": {t.name: t.columns_sql for t in TABLES},
        "product_cutover": False,
    }
    return inputs, inventory, m1_config, taxonomy, context


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--inventory", default="artifacts/gold-conformed-m2-inventory.json"
    )
    parser.add_argument("--m1-report", default="artifacts/gold-conformed-m1-write.json")
    parser.add_argument("--expected-release-id", type=build_id)
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args(argv)
    root = Path(__file__).resolve().parents[2]
    inputs, inventory, config, taxonomy, context = prepare(root, args)
    release = fingerprint(inputs)
    if args.execute_writes and args.expected_release_id != release:
        raise ValueError(
            "WRITE requires the expected release ID from the current M2 PLAN"
        )
    if not hasattr(time, "tzset"):
        raise RuntimeError("Run this CLI in the Linux Spark service")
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
            core, _ = build_candidate(
                (r.asDict(recursive=True) for r in source["weather"].toLocalIterator()),
                (r.asDict(recursive=True) for r in source["trends"].toLocalIterator()),
                config=config,
                taxonomy=taxonomy,
                build_inputs=inputs,
                gold_run_id="gold_run:" + uuid.uuid4().hex,
                built_at=datetime.now(timezone.utc),
            )
            service_rows = {}
            for name in INPUT_KEYS:
                actual_schema = [
                    {
                        "name": f.name,
                        "type": f.dataType.simpleString(),
                        "nullable": f.nullable,
                    }
                    for f in source[name].schema
                ]
                if actual_schema != inventory["profiles"][name]["schema"]:
                    raise ValueError(f"Silver schema changed after inventory: {name}")
                service_rows[name] = [
                    r.asDict(recursive=True) for r in source[name].toLocalIterator()
                ]
                if len(service_rows[name]) != inventory["profiles"][name]["row_count"]:
                    raise ValueError(f"Silver count changed after inventory: {name}")
            rows, report = build_services(
                core, service_rows, context=context, build_inputs=inputs
            )
            foody_profile = inventory["profiles"]["foody_place_observation"]
            for key, field in (
                ("priced", "valid_price_rows"),
                ("rated", "valid_rating_rows"),
                ("priced_and_rated", "valid_price_and_rating_rows"),
            ):
                if report["foody"][key] != foody_profile[field]:
                    raise ValueError(f"Foody eligibility changed: {key}")
            if (
                report["table_counts"]["fact_transport_offer_snapshot"]
                != inventory["profiles"]["vexere_offer"]["eligible_gold_rows"]
                or report["review_occurrences"]
                != inventory["profiles"]["review"]["row_count"]
                or report["review_aspect_occurrences"]
                != inventory["profiles"]["review_aspect_sentiment"]["row_count"]
            ):
                raise ValueError(
                    "Service Fact reconciliation differs from pinned inventory"
                )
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
                        f"Mapped columns differ from contract: {table.name}"
                    )
                frame = spark.createDataFrame(rows[table.name], schema).cache()
                frames[table.name] = frame
                if frame.count() != len(rows[table.name]):
                    raise ValueError(f"Spark row count mismatch: {table.name}")
                target = table.qualified_name(NAMESPACE)
                if spark.catalog.tableExists(target) and schema_signature(
                    spark.table(target).schema
                ) != schema_signature(schema):
                    raise ValueError(f"Existing candidate schema differs: {target}")
            if prepare(root, args)[0] != inputs:
                raise ValueError("M2 inputs/code/config changed during build")
            pins = (
                write_frames(spark, frames, expected, release, TABLES, KEYS)
                if args.execute_writes
                else {}
            )
            report.update(
                {
                    "mode": "WRITE" if args.execute_writes else "PLAN",
                    "namespace": f"travel.{NAMESPACE}",
                    "build_inputs": inputs,
                    "spark_schema_verified": True,
                    "logical_keys_verified": True,
                    "table_snapshots": pins,
                    "trino_verified": False,
                    "api_cutover_performed": False,
                    "qdrant_modified": False,
                }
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
