"""Materialize reviewed geographic scopes or recompute OSM links from Iceberg."""

import argparse
import json
from collections import Counter
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

from scripts.gold.load_destination import validate_rows
from scripts.gold.load_region_province import current_snapshot, require_table
from scripts.silver.commit_weather import table_write_lock
from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.gold import destination_boundary as boundary
from travel_intelligence.gold import osm_geographic_assignment as assignment
from travel_intelligence.ingestion.osm import DEFAULT_PBF, ROOT, digest, file_hash

PROVINCE = "travel.gold_v2.province"
DESTINATION = "travel.gold_v2.destination"
BOUNDARY = "travel.gold_v2.destination_boundary"
PLACE = "travel.silver_v2.osm_place"
LINK = "travel.gold_v2.osm_place_destination"
DDL = ROOT / "infra/spark/sql/gold_v2_osm_geography.sql"


def snapshot(spark, table):
    spark.catalog.refreshTable(table)
    value = current_snapshot(spark, table)
    return str(value) if value else None


def summary(spark, table, version):
    if not version:
        return {}
    return (
        spark.table(table + ".snapshots")
        .where(F.col("snapshot_id") == int(version))
        .select("summary")
        .first()
        .summary
    )


def capture(spark, target, args):
    tables = [PROVINCE, DESTINATION]
    if target == LINK:
        tables.extend([BOUNDARY, PLACE])
    pins = {t: snapshot(spark, t) for t in tables}
    missing = [t for t in tables if not pins[t]]
    if missing:
        raise ValueError(f"Materialize missing inputs first: {missing}")
    module = boundary if target == BOUNDARY else assignment
    inputs = {
        "snapshots": pins,
        "logic": file_hash(Path(module.__file__)),
        "writer": file_hash(Path(__file__)),
        "ddl": file_hash(DDL),
        "stage": args.stage,
        "contract": "osm-geography-v1",
    }
    if target == BOUNDARY:
        inputs.update(boundary.source_inputs(args.pbf, args.as_of))
    else:
        parents = summary(spark, BOUNDARY, pins[BOUNDARY])
        refs = json.loads(parents["geo.inputs"])["snapshots"]
        if any(refs[t] != pins[t] for t in (PROVINCE, DESTINATION)):
            raise ValueError("Catalog has changed. Refresh destination_boundary first")
        if datetime.fromisoformat(parents["geo.as-of"]) > args.as_of:
            raise ValueError("Boundary is newer than the run cutoff")
        osm = summary(spark, PLACE, pins[PLACE])
        if datetime.fromisoformat(osm["osm.snapshot-at"]) > args.as_of:
            raise ValueError("OSM snapshot is newer than the run cutoff")
    return inputs


def assign(places, scopes, destinations, before, when):
    index = assignment.GeographicIndex(scopes, destinations)
    prior = {tuple(r[:-1]): r.assigned_at for r in before}
    seen = set()
    counts = Counter()
    rows = []
    for place in places.select(
        "osm_type", "osm_id", "latitude", "longitude", "geometry"
    ).toLocalIterator():
        identity = (place.osm_type, place.osm_id)
        if identity in seen:
            raise ValueError(f"Duplicate OSM object: {identity}")
        seen.add(identity)
        matches = list(index.matches(place))
        if not matches or len(matches) != len({m[0] for m in matches}):
            raise ValueError(f"Missing or duplicate assignment keys for {identity}")
        for match in matches:
            values = identity + match
            counts[match[-1]] += 1
            rows.append((*values, prior.get(values, when)))
    if not seen:
        raise ValueError("Empty osm_place snapshot")
    return rows, {"osm_place": len(seen), **counts}


def compute(spark, target, inputs, before, args):
    def read(table):
        return spark.read.option("snapshot-id", inputs["snapshots"][table]).table(table)

    destinations = read(DESTINATION).collect()
    validate_rows([r.asDict() for r in destinations])
    active = (
        read(PROVINCE)
        .where(
            (F.col("valid_from") <= args.as_of.date())
            & (F.col("valid_to").isNull() | (F.col("valid_to") >= args.as_of.date()))
        )
        .collect()
    )
    provinces = {p.province_id: p.name for p in active}
    if (
        len(active) != 63
        or len(provinces) != 63
        or any(d.province_id not in provinces for d in destinations)
    ):
        raise ValueError("Expected the reviewed VN63 province catalog")
    if target == BOUNDARY:
        rows = boundary.build_boundaries(
            args.pbf, inputs["snapshot_at"], provinces, destinations
        )
        counts = dict(Counter(r[-1] for r in rows))
    else:
        rows, counts = assign(
            read(PLACE),
            read(BOUNDARY).collect(),
            destinations,
            before,
            args.as_of.astimezone(timezone.utc),
        )
    counts.update(destination=len(destinations), province=len(active), output=len(rows))
    return rows, counts


def run(spark, args):
    target = BOUNDARY if args.stage == "boundary" else LINK
    schema = require_table(spark, target.split(".")[-1])
    inputs = capture(spark, target, args)
    version = digest(inputs)
    original = snapshot(spark, target)
    previous = summary(spark, target, original)
    if previous.get("gold.build-id") != version:
        if original and "geo.inputs" not in previous:
            raise ValueError(f"Unrecognized existing snapshot of {target}")
        if original and datetime.fromisoformat(previous["geo.as-of"]) > args.as_of:
            raise ValueError("Refusing to overwrite a newer run")
        before = (
            spark.read.option("snapshot-id", original).table(target).collect()
            if original
            else []
        )
        rows, counts = compute(spark, target, inputs, before, args)
        frame = spark.createDataFrame(rows, schema=schema).coalesce(2)
        print(f"{target}: {counts}", flush=True)

    with ExitStack() as locks:
        for table in [*inputs["snapshots"], target]:
            locks.enter_context(table_write_lock(spark, table))
        if inputs != capture(spark, target, args):
            raise ValueError("Geography inputs changed during processing. Retry")
        current = snapshot(spark, target)
        committed = summary(spark, target, current)
        status = "skipped"
        if committed.get("gold.build-id") != version:
            if current != original:
                raise ValueError("Target changed during processing. Retry")
            properties = {
                "gold.build-id": version,
                "geo.inputs": json.dumps(inputs, sort_keys=True),
                "geo.as-of": args.as_of.isoformat(),
                "geo.counts": json.dumps(counts),
            }
            writer = frame.writeTo(target)
            for k, v in properties.items():
                writer = writer.option("snapshot-property." + k, v)
            if current:
                writer = writer.option("isolation-level", "serializable").option(
                    "validate-from-snapshot-id", current
                )
            writer.overwrite(F.lit(True))
            if args.fail_after_commit:
                raise RuntimeError("Requested interruption after geography commit")
            current = snapshot(spark, target)
            committed = summary(spark, target, current)
            status = "written"
        counts = json.loads(committed["geo.counts"])
        if (
            committed["gold.build-id"] != version
            or int(committed["total-records"]) != counts["output"]
        ):
            raise ValueError("Committed Iceberg version or count mismatch")
        return {
            "target": target,
            "status": status,
            "data_version": version,
            "snapshot_id": current,
            "inputs": inputs,
            "row_counts": counts,
            "as_of": args.as_of.isoformat(),
            "rows_updated": 0 if status == "skipped" else counts["output"],
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", required=True, choices=["boundary", "assignment"])
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--pbf", type=Path, default=DEFAULT_PBF)
    parser.add_argument("--fail-after-commit", action="store_true")
    args = parser.parse_args()
    zone = ZoneInfo("Asia/Ho_Chi_Minh")
    if args.as_of and args.as_of.tzinfo is None:
        parser.error("Include the timezone offset in --as-of")
    args.as_of = args.as_of.astimezone(zone) if args.as_of else datetime.now(zone)
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    try:
        print(json.dumps(run(spark, args), ensure_ascii=False), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
