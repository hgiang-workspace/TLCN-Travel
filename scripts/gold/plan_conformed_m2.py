"""Read-only M2 input inventory. No DDL, writes, latest fallback or API changes."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import time
from pathlib import Path

from travel_intelligence.gold.conformed_contracts import (
    NAMESPACE,
    TABLE_BY_NAME,
)
from travel_intelligence.gold.conformed_m1 import fingerprint

VERSION = "gold-conformed-m2-inventory-v1"
KEYS = {
    "foody_place_observation": ("observation_sk",),
    "vexere_offer": ("offer_sk",),
    "source_record": ("source_record_sk",),
    "source_place": ("source_place_version_sk",),
    "source_record_place": ("source_record_place_sk",),
    "place_rating_observation": ("rating_observation_sk",),
    "place_rating_aspect_observation": ("rating_aspect_observation_sk",),
    "place_price_observation": ("price_observation_sk",),
    "review": ("review_sk",),
    "review_sentiment": ("review_sk", "enrichment_generation_id"),
    "review_aspect_sentiment": (
        "review_sk",
        "enrichment_generation_id",
        "aspect_code",
    ),
    "data_quality_issue": ("quality_issue_sk",),
}


def valid_snapshot(value) -> bool:
    return (
        isinstance(value, str)
        and value.isascii()
        and value.isdigit()
        and 0 < int(value) <= 2**63 - 1
        and str(int(value)) == value
    )


def valid_build(value) -> bool:
    return (
        isinstance(value, str)
        and re.fullmatch(r"sha256:[0-9a-f]{64}", value) is not None
    )


def source_for(table: str) -> str:
    if table not in KEYS:
        raise ValueError("Table is outside the M2 inventory allowlist")
    return {"foody_place_observation": "foody", "vexere_offer": "vexere"}.get(
        table,
        "tripadvisor",
    )


def validate_manifest(value: dict) -> None:
    if (
        value.get("version") != VERSION
        or set(value.get("snapshots", {})) != set(KEYS)
        or set(value.get("baseline_rows", {})) != set(KEYS)
        or set(value.get("source_builds", {})) != {"foody", "vexere", "tripadvisor"}
    ):
        raise ValueError("Incomplete/unsupported M2 input manifest")
    if not all(valid_snapshot(v) for v in value["snapshots"].values()):
        raise ValueError("Snapshots must be exact positive 64-bit ID strings")
    if not all(valid_build(v) for v in value["source_builds"].values()):
        raise ValueError("Expected exact source Silver build IDs")
    if any(type(n) is not int or n < 0 for n in value["baseline_rows"].values()):
        raise ValueError("Expected nonnegative baseline row counts")


def validate_m1_report(report: dict) -> None:
    if (
        report.get("mode") != "WRITE"
        or report.get("namespace") != f"travel.{NAMESPACE}"
        or not valid_build(report.get("release_id"))
        or set(report.get("table_snapshots", {})) != set(TABLE_BY_NAME)
        or not isinstance(report.get("build_inputs"), dict)
        or fingerprint(report.get("build_inputs")) != report["release_id"]
    ):
        raise ValueError("Expected the complete acknowledged M1 WRITE report")
    for name, pin in report["table_snapshots"].items():
        if (
            pin.get("table") != f"travel.{NAMESPACE}.{name}"
            or not valid_snapshot(pin.get("snapshot_id"))
            or pin.get("spark_snapshot_verified") is not True
            or type(pin.get("row_count")) is not int
            or pin["row_count"] <= 0
            or report.get("table_counts", {}).get(name) != pin["row_count"]
        ):
            raise ValueError(f"Invalid M1 table pin: {name}")
    # This validates the saved Spark acknowledgement, not a live Trino query.
    # Owner-reported Trino/retry evidence is recorded in the M1 task document.


def profile_issues(row_count, unique_keys, null_key_rows, baseline) -> list[str]:
    issues = []
    if row_count != unique_keys:
        issues.append("DUPLICATE_LOGICAL_KEYS")
    if null_key_rows:
        issues.append("NULL_LOGICAL_KEY")
    if row_count != baseline:
        issues.append("ROW_COUNT_DIFFERS_FROM_RECORDED_BASELINE")
    return issues


def profile_frame(frame, name: str, baseline: int) -> dict:
    from pyspark.sql import functions as F

    schema = [
        {"name": f.name, "type": f.dataType.simpleString(), "nullable": f.nullable}
        for f in frame.schema
    ]
    # Explicit grouping avoids treating a partial key schema as a valid empty set.
    missing = sorted((set(KEYS[name]) | {"silver_build_id"}) - set(frame.columns))
    if missing:
        return {
            "schema": schema,
            "missing_key_fields": missing,
            "issues": ["MISSING_REQUIRED_KEY_FIELDS"],
        }
    key_null = F.lit(False)
    for key in KEYS[name]:
        key_null = key_null | F.col(key).isNull()
    metrics = [
        F.count("*").alias("row_count"),
        F.countDistinct(F.struct(*[F.col(k) for k in KEYS[name]])).alias("unique_keys"),
        F.sum(F.when(key_null, 1).otherwise(0)).alias("null_key_rows"),
    ]
    if name == "foody_place_observation":
        columns = set(frame.columns)
        required = {
            "rating_source",
            "rating_scale",
            "rating_scale_verified",
            "price_min_source",
            "price_max_source",
            "currency",
            "price_unit_verified",
        }
        if required <= columns:

            def finite(column):
                return (
                    F.col(column).isNotNull()
                    & ~F.isnan(column)
                    & (F.abs(F.col(column)) != float("inf"))
                )

            price = (
                F.col("price_unit_verified")
                & (F.col("currency") == "VND")
                & finite("price_min_source")
                & finite("price_max_source")
                & (F.col("price_min_source") >= 0)
                & (F.col("price_max_source") >= F.col("price_min_source"))
            )
            rating = (
                F.col("rating_scale_verified")
                & (F.col("rating_scale") == 10)
                & finite("rating_source")
                & F.col("rating_source").between(0, 10)
            )
            for alias, condition in [
                ("valid_price_rows", price),
                ("valid_rating_rows", rating),
                ("valid_price_and_rating_rows", price & rating),
            ]:
                metrics.append(F.sum(F.when(condition, 1).otherwise(0)).alias(alias))
    if name == "vexere_offer" and {
        "route_screening_status",
        "quality_codes",
        "price_vnd",
        "duration_min",
    } <= set(frame.columns):
        accepted = F.col("route_screening_status") == "accepted"
        eligible = (
            accepted
            & (F.size("quality_codes") == 0)
            & (F.col("price_vnd") > 0)
            & (F.col("duration_min") > 0)
        )
        for alias, condition in [
            ("accepted_rows", accepted),
            ("eligible_gold_rows", eligible),
        ]:
            metrics.append(F.sum(F.when(condition, 1).otherwise(0)).alias(alias))
    if name == "review" and "review_created_at_utc" in frame.columns:
        metrics += [
            F.count("review_created_at_utc").alias("with_posted_date"),
            F.min("review_created_at_utc").alias("first_posted_date"),
            F.max("review_created_at_utc").alias("last_posted_date"),
        ]
    profile = frame.agg(*metrics).collect()[0].asDict(recursive=True)
    for key, value in list(profile.items()):
        if hasattr(value, "isoformat"):
            profile[key] = value.isoformat()
        elif value is None and key not in {"first_posted_date", "last_posted_date"}:
            profile[key] = 0
    profile["schema"] = schema
    profile["issues"] = profile_issues(
        profile["row_count"],
        profile["unique_keys"],
        profile["null_key_rows"],
        baseline,
    )
    if "enrichment_generation_id" in frame.columns:
        groups = frame.groupBy("enrichment_generation_id").count()
        profile["enrichment_generation_count"] = groups.count()
        profile["enrichment_generation_counts"] = [
            r.asDict()
            for r in groups.orderBy("enrichment_generation_id").limit(100).collect()
        ]
        profile["generation_list_truncated"] = (
            profile["enrichment_generation_count"] > 100
        )
    return profile


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--m1-report", default="artifacts/gold-conformed-m1-write.json")
    args = parser.parse_args(argv)
    root = Path(__file__).resolve().parents[2]
    manifest_path = root / "configs/gold/conformed_m2_inputs.json"
    manifest_bytes = manifest_path.read_bytes()
    manifest = json.loads(manifest_bytes.decode("utf-8-sig"))
    validate_manifest(manifest)
    report_path = (root / args.m1_report).resolve()
    report_path.relative_to((root / "artifacts").resolve())
    m1_bytes = report_path.read_bytes()
    m1 = json.loads(m1_bytes.decode("utf-8-sig"))
    validate_m1_report(m1)
    if not hasattr(time, "tzset"):
        raise RuntimeError("Run this inventory inside the Linux Spark service")
    os.environ["TZ"] = "UTC"
    time.tzset()

    from pyspark.sql import functions as F

    from scripts.smoke.spark_iceberg_smoke import build_spark

    spark = build_spark()
    profiles = {}
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        for name in KEYS:
            source = source_for(name)
            pin = {
                "table": f"travel.silver_v2.{name}",
                "snapshot_id": manifest["snapshots"][name],
                "silver_build_id": manifest["source_builds"][source],
            }
            frame = spark.read.option("snapshot-id", pin["snapshot_id"]).table(
                pin["table"]
            )
            if "silver_build_id" not in frame.columns:
                raise ValueError(
                    f"Missing Silver build ownership column: {pin['table']}"
                )
            frame = frame.where(
                F.col("silver_build_id") == pin["silver_build_id"]
            ).cache()
            try:
                profiles[name] = {
                    "source": source,
                    **pin,
                    **profile_frame(
                        frame,
                        name,
                        manifest["baseline_rows"][name],
                    ),
                }
            finally:
                frame.unpersist()
        if (
            manifest_path.read_bytes() != manifest_bytes
            or report_path.read_bytes() != m1_bytes
        ):
            raise ValueError("Input manifest/M1 report changed during inventory")
        ready = all(not p["issues"] for p in profiles.values())
        result = {
            "mode": "INVENTORY",
            "inventory_version": VERSION,
            "m1_release_id": m1["release_id"],
            "source_table_count": len(profiles),
            "ready_for_m2_builder": ready,
            "ready_for_write": False,
            "writes_performed": False,
            "product_cutover_performed": False,
            "profiles": profiles,
            "input_manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
            "m1_write_report_sha256": hashlib.sha256(m1_bytes).hexdigest(),
            "scope_note": (
                "Pinned metadata/count/key inspection; "
                "not conformed M2 mapping or publication"
            ),
        }
        result["inventory_id"] = fingerprint(result)
        print(json.dumps(result, ensure_ascii=True, indent=2, allow_nan=False))
        if not ready:
            raise SystemExit(2)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
