"""Plan or append a province Gold build; keep old Foody Gold unchanged."""

import argparse
import hashlib
import json
import re
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from scripts.gold.plan_foody_geography import plan
from scripts.smoke.spark_iceberg_smoke import build_spark

SOURCE = "travel.silver_v2.foody_place_observation"
TARGET = "travel.gold_v2.fact_foody_province"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-snapshot-id", type=int, required=True)
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
    parser.add_argument(
        "--mapping", type=Path,
        default=Path(__file__).resolve().parents[2]
        / "configs/geography/foody_province_63.csv",
    )
    args = parser.parse_args()

    root = Path(__file__).resolve().parents[2]
    ddl_path = root / "infra/spark/sql/gold_v2_foody_province.sql"

    mapping_hash = hashlib.sha256(args.mapping.read_bytes()).hexdigest()
    build_inputs = {
        "source": SOURCE,
        "mapping_sha256": mapping_hash,
        "aggregation_sha256": hashlib.sha256(
            Path(__file__).with_name("plan_foody_geography.py").read_bytes()
        ).hexdigest(),
        "geography_version": "vn63-2024-12-31",
        "silver_snapshot_id": args.silver_snapshot_id,
        "silver_build_id": args.silver_build_id,
        "builder_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "ddl_sha256": hashlib.sha256(ddl_path.read_bytes()).hexdigest(),
        "contract_version": "foody-province-gold-v1",
    }
    gold_build_id = (
        "sha256:"
        + hashlib.sha256(
            json.dumps(
                build_inputs,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()
    )

    if args.execute_writes and args.expected_build_id != gold_build_id:
        raise ValueError("WRITE requires expected build ID from current PLAN")
    summary = plan(args)
    if summary["build_inputs"]["mapping_sha256"] != mapping_hash:
        raise ValueError("Mapping changed during planning")
    spark = build_spark()
    try:
        if args.execute_writes and args.expected_build_id != gold_build_id:
            raise ValueError("WRITE requires expected build ID from current PLAN")
        spark.conf.set("spark.sql.session.timeZone", "UTC")

        source_count = summary["silver_rows"]
        rows = []
        for province in summary["province_summary"]:
            rows.append({
                **{k: v for k, v in province.items() if k != "rating_mean"},
                "rating_sum": (round(province["rating_sum"], 8)
                               if province["rating_sum"] is not None else None),
                "gold_build_id": gold_build_id,
                "silver_build_id": args.silver_build_id,
                "silver_snapshot_id": args.silver_snapshot_id,
                "mapping_sha256": mapping_hash,
                "geography_version": "vn63-2024-12-31",
            })
        gold_count = len(rows)
        if len({r["province_id"] for r in rows}) != gold_count:
            raise ValueError("Duplicate province keys")

        ddl = ddl_path.read_text(encoding="utf-8")
        match = re.search(r"fact_foody_province\s*\((.*?)\)\s*USING", ddl, re.S)
        if not match:
            raise ValueError("Unexpected Gold DDL")
        parsed = (
            spark._jsparkSession.sessionState()
            .sqlParser()
            .parseTableSchema(match.group(1))
        )
        expected = StructType.fromJson(json.loads(parsed.json()))

        gold = spark.createDataFrame(rows, expected).cache()

        def types(schema):
            return {field.name: field.dataType.simpleString() for field in schema}

        if types(gold.schema) != types(expected):
            raise ValueError("Gold column names/types differ from DDL")
        for field in expected:
            if (
                not field.nullable
                and gold.where(F.col(field.name).isNull()).limit(1).count()
            ):
                raise ValueError(f"Required Gold field is NULL: {field.name}")
        if spark.catalog.tableExists(TARGET):
            actual = spark.table(TARGET).schema
            if types(actual) != types(expected) or {
                f.name: f.nullable for f in actual
            } != {f.name: f.nullable for f in expected}:
                raise ValueError("Existing Gold schema differs from DDL")
        gold = gold.select(*expected.fieldNames())
        result = {"status": "plan_only", "snapshot_id": None}
        if args.execute_writes:
            spark.sql(ddl)
            existing = (
                spark.table(TARGET)
                .where(F.col("gold_build_id") == gold_build_id)
                .select(*gold.columns)
            )

            def same(left, right):
                return (
                    left.count() == gold_count
                    and not left.exceptAll(right).limit(1).count()
                    and not right.exceptAll(left).limit(1).count()
                )

            if existing.count():
                if not same(existing, gold):
                    raise ValueError("Existing build differs; refusing write")
                result["status"] = "already_present"
            else:
                gold.writeTo(TARGET).append()
                result["status"] = "written"
            spark.catalog.refreshTable(TARGET)
            refs = spark.sql(
                f"SELECT snapshot_id FROM {TARGET}.refs WHERE name = 'main'"
            ).collect()
            if len(refs) != 1:
                raise ValueError("Cannot resolve Gold snapshot; inspect before retry")
            snapshot_id = int(refs[0]["snapshot_id"])
            committed = (
                spark.read.option("snapshot-id", str(snapshot_id))
                .table(TARGET)
                .where(F.col("gold_build_id") == gold_build_id)
                .select(*gold.columns)
            )
            if not same(committed, gold):
                raise ValueError("Gold verification failed; inspect before retry")
            result.update(snapshot_id=snapshot_id, spark_snapshot_verified=True)

        report = {
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "writes_authorized": args.execute_writes,
            "write_result": result,
            "trino_verified": False,
            "target": TARGET,
            "gold_build_id": gold_build_id,
            "build_inputs": build_inputs,
            "silver_rows": source_count,
            "eligible_gold_rows": gold_count,
            "represented_place_count": sum(r["place_count"] for r in rows),
            "rated_place_count": sum(r["rated_place_count"] for r in rows),
            "priced_place_count": sum(r["priced_place_count"] for r in rows),
            "region_summary": summary["region_summary"],
            "gold_ddl_verified": True,
            "note": (
                "Historical source-label rollup; not verified entity geography. "
                "Rating sums rounded to 8 decimals for repeatable comparison."
            ),
        }
        print(
            json.dumps(
                report,
                ensure_ascii=False,
                indent=2,
                default=str,
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
