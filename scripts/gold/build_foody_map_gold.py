"""Build a new Foody map detail release; default read-only PLAN."""

import argparse
import csv
import hashlib
import json
import re
from collections import Counter
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

import travel_intelligence.gold.foody_map as measures
from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.gold.foody_map import (
    aggregate,
    project_record,
    province_summary,
)

SOURCE = "travel.silver_v2.foody_place_observation"
TARGET = "travel.gold_v2.fact_foody_map_place"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-snapshot-id", type=int, required=True)
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
    args = parser.parse_args()

    root = Path(__file__).resolve().parents[2]
    ddl_path = root / "infra/spark/sql/gold_v2_foody_map_place.sql"

    mapping_path = root / "configs/geography/foody_province_63.csv"
    boundary_path = root / "artifacts/geography/vietnam-adm1-hdx-2020.geojson"
    crosswalk_path = root / "artifacts/geography/vietnam-adm1-hdx-2020-crosswalk.csv"
    mapping_bytes = mapping_path.read_bytes()
    boundary_bytes = boundary_path.read_bytes()
    crosswalk_bytes = crosswalk_path.read_bytes()
    mapping = list(csv.DictReader(mapping_bytes.decode("utf-8-sig").splitlines()))
    if len(mapping) != 64 or len({r["source_label"] for r in mapping}) != 64:
        raise ValueError("Expected 64 unique source labels")
    lookup = {r["source_label"]: r for r in mapping}
    links = list(csv.DictReader(crosswalk_bytes.decode("utf-8-sig").splitlines()))
    shape_to_province = {r["shape_id"]: r["province_id"] for r in links}
    geo = json.loads(boundary_bytes)
    geometries = {
        shape_to_province[f["properties"]["shapeID"]]: f["geometry"]
        for f in geo["features"]
    }
    if len(geometries) != 63 or set(geometries) != {r["province_id"] for r in mapping}:
        raise ValueError("Boundary crosswalk must cover all 63 provinces")
    mapping_hash = hashlib.sha256(mapping_bytes).hexdigest()
    boundary_hash = hashlib.sha256(boundary_bytes).hexdigest()
    build_inputs = {
        "source": SOURCE,
        "mapping_sha256": mapping_hash,
        "boundary_sha256": boundary_hash,
        "crosswalk_sha256": hashlib.sha256(crosswalk_bytes).hexdigest(),
        "measures_sha256": hashlib.sha256(
            Path(measures.__file__).read_bytes()
        ).hexdigest(),
        "silver_snapshot_id": args.silver_snapshot_id,
        "silver_build_id": args.silver_build_id,
        "builder_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "ddl_sha256": hashlib.sha256(ddl_path.read_bytes()).hexdigest(),
        "contract_version": "foody-map-place-v1",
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

    spark = build_spark()
    try:
        if args.execute_writes and args.expected_build_id != gold_build_id:
            raise ValueError("WRITE requires expected build ID from current PLAN")
        spark.conf.set("spark.sql.session.timeZone", "UTC")

        source = (
            spark.read.option("snapshot-id", str(args.silver_snapshot_id))
            .table(SOURCE)
            .where(F.col("silver_build_id") == args.silver_build_id)
            .cache()
        )

        source_count = source.count()
        if source_count == 0:
            raise ValueError("Requested Silver build is empty")

        if source.select("observation_sk").distinct().count() != source_count:
            raise ValueError("Duplicate Silver offer keys")

        raw_rows = [r.asDict() for r in source.collect()]
        if any(not r["observation_sk"] for r in raw_rows):
            raise ValueError("NULL observation key")
        urls = [r["source_url"] for r in raw_rows if r["source_url"]]
        if len(urls) != len(set(urls)):
            raise ValueError("Duplicate source URLs require resolution")
        rows = []
        for row in raw_rows:
            label = (row["province_raw"] or "").strip() or (
                row["city_raw"] or ""
            ).strip()
            if label not in lookup:
                raise ValueError(f"Unmapped source label: {label}")
            province = lookup[label]
            result = project_record(row, province, geometries[province["province_id"]])
            result.update(
                gold_build_id=gold_build_id,
                silver_snapshot_id=args.silver_snapshot_id,
                mapping_sha256=mapping_hash,
                boundary_sha256=boundary_hash,
            )
            rows.append(result)
        gold_count = len(rows)
        if gold_count != source_count:
            raise ValueError("Gold count differs from Silver")

        ddl = ddl_path.read_text(encoding="utf-8")
        match = re.search(r"fact_foody_map_place\s*\((.*?)\)\s*USING", ddl, re.S)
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
            "totals": aggregate(rows),
            "province_summary": province_summary(rows),
            "location_status_counts": dict(Counter(
                row["location_status"] for row in rows
            )),
            "gold_ddl_verified": True,
            "note": (
                "All Silver observations preserved. Price/rating validity independent. "
                "Points screened against historical 2020 boundary; "
                "not location verification."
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
