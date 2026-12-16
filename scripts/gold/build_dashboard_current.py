"""Build current dashboard facts from pinned Silver; writes require --execute-writes."""

import argparse
import csv
import hashlib
import json
import re
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

from scripts.silver.commit_weather import signature, table_write_lock  # noqa: E402
from scripts.silver.load_google_trends_daily import snapshot  # noqa: E402
from scripts.smoke.spark_iceberg_smoke import build_spark  # noqa: E402
from travel_intelligence.gold import dashboard_current as facts  # noqa: E402
from travel_intelligence.ingestion.bronze_read import (  # noqa: E402
    BronzeObjectPin,
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.osm import object_store  # noqa: E402

DDL = ROOT / "infra/spark/sql/gold_dashboard_current.sql"
BOUNDARY = ROOT / "artifacts/geography/vietnam-adm1-hdx-2020.geojson"
CROSSWALK = ROOT / "artifacts/geography/vietnam-adm1-hdx-2020-crosswalk.csv"


def definition(spark, table):
    from pyspark.sql.types import StructType

    match = re.search(
        rf"CREATE TABLE IF NOT EXISTS {re.escape(table)}\s*\((.*?)\)\s*"
        r"USING iceberg\s*TBLPROPERTIES\s*\(.*?\);",
        DDL.read_text(),
        re.S,
    )
    if not match:
        raise ValueError(f"Missing DDL: {table}")
    parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(match[1])
    return match[0], StructType.fromJson(json.loads(parsed.json()))


def summary(spark, table, sid):
    if sid is None:
        return {}
    return dict(
        spark.sql(f"SELECT summary FROM {table}.snapshots WHERE snapshot_id={int(sid)}")
        .first()
        .summary
    )


def resolve_pin(spark, table, cutoff, overrides):
    if not spark.catalog.tableExists(table):
        raise ValueError(f"Missing input {table}; materialize its upstream asset first")
    if table in overrides:
        sid = overrides[table]
    else:
        stamp = cutoff.astimezone(timezone.utc).replace(tzinfo=None).isoformat(sep=" ")
        row = spark.sql(
            f"SELECT snapshot_id FROM {table}.history "
            f"WHERE is_current_ancestor AND made_current_at <= TIMESTAMP '{stamp}' "
            "ORDER BY made_current_at DESC LIMIT 1"
        ).first()
        sid = int(row.snapshot_id) if row else None
    if sid is None:
        raise ValueError(f"No committed input snapshot for {table} at the run cutoff")
    return sid


def trends_context(spark, table, sid, rows):
    """Reconstruct first accepted capture per key from the Silver snapshot lineage."""
    from travel_intelligence.ingestion.google_trends_daily import fingerprint

    current = summary(spark, table, sid)
    metadata = json.loads(current["silver.input-pins"])
    pins = tuple(BronzeObjectPin(**p) for p in metadata["bronze_pins"])
    store = object_store()
    if pin_bronze_objects(store, [p.manifest_key for p in pins]) != tuple(
        sorted(pins, key=lambda p: p.manifest_key)
    ):
        raise ValueError("Trends Bronze differs from committed Silver lineage")
    expected = {
        tuple(
            r[k] for k in ("province_id", "keyword", "search_geo", "observation_date")
        ): r
        for r in rows
    }
    output = {}
    reader = BronzeSnapshotReader(store, allowed_sources={"google_trends"})
    for record in reader.records(pins):
        payload = json.loads(record["payload_json"])
        point = payload["timeline_point"]
        if point.get("isPartial") is not False:
            continue
        day = datetime.fromtimestamp(int(point["time"]), timezone.utc).date()
        key = (payload["province_id"], payload["keyword"], payload["search_geo"], day)
        if key not in expected or key in output:
            continue
        if point["value"] != [expected[key]["interest_score"]]:
            raise ValueError("Accepted Trends value differs from first Bronze capture")
        query = {
            k: v
            for k, v in payload.items()
            if k not in {"timeline_point", "normalization_scope", "metric"}
        }
        output[key] = {
            "normalization_group": fingerprint(query).removeprefix("sha256:"),
            "request_start": date.fromisoformat(payload["start"]),
            "request_end": date.fromisoformat(payload["end"]),
        }
    if set(output) != set(expected):
        raise ValueError(
            "Cannot trace every accepted Trends point to its normalization window"
        )
    return output, metadata["bronze_pins"]


def load(spark, kind, args):
    from pyspark.sql import functions as F

    table = facts.target(kind)
    source = "travel.silver_v2." + facts.SOURCES[kind]
    overrides = dict(args.input_snapshot)
    required = [
        source,
        *["travel.gold_v2." + n for n in ("province", "destination", "region")],
    ]
    pins = {t: resolve_pin(spark, t, args.as_of, overrides) for t in required}
    catalog = {
        name: [
            r.asDict()
            for r in spark.read.option("snapshot-id", pins["travel.gold_v2." + name])
            .table("travel.gold_v2." + name)
            .collect()
        ]
        for name in ("province", "destination", "region")
    }
    rows = [
        r.asDict(recursive=True)
        for r in spark.read.option("snapshot-id", pins[source])
        .table(source)
        .toLocalIterator()
    ]
    ddl, schema = definition(spark, table)
    inputs = {
        "snapshots": pins,
        "logic": {
            str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in (
                Path(__file__),
                Path(facts.__file__),
                DDL,
                ROOT / "src/travel_intelligence/gold/foody_map.py",
            )
        },
    }
    if kind in {"weather", "trends"}:
        inputs["closed_before_month"] = args.as_of.date().replace(day=1).isoformat()
    contexts, geometries = None, None
    if kind == "trends":
        contexts, inputs["bronze_pins"] = trends_context(
            spark, source, pins[source], rows
        )
    if kind == "foody":
        inputs["boundary_sha256"] = hashlib.sha256(BOUNDARY.read_bytes()).hexdigest()
        inputs["crosswalk_sha256"] = hashlib.sha256(CROSSWALK.read_bytes()).hexdigest()
        links = {
            r["shape_id"]: r["province_id"].removeprefix("vn63:")
            for r in csv.DictReader(CROSSWALK.open())
        }
        geometries = {
            links[f["properties"]["shapeID"]]: f["geometry"]
            for f in json.loads(BOUNDARY.read_text())["features"]
        }
    if kind == "transport":
        inputs["screening_methods"] = json.loads(
            summary(spark, source, pins[source])["transport.screening-methods"]
        )
        facts.api_projection(kind, inputs)
    output, quality = facts.build_rows(
        kind, rows, catalog, as_of=args.as_of, contexts=contexts, geometries=geometries
    )
    output = [{k: r[k] for k in schema.names} for r in output]
    frame = spark.createDataFrame(output, schema)
    version = "sha256:" + facts.fingerprint(inputs)
    before = None
    status = "planned"
    if args.execute_writes:
        with table_write_lock(spark, table):
            if any(snapshot(spark, t) != sid for t, sid in pins.items()):
                raise ValueError(
                    "Input advanced after run cutoff; retry with fresh pins"
                )
            if any(
                hashlib.sha256((ROOT / p).read_bytes()).hexdigest() != digest
                for p, digest in inputs["logic"].items()
            ):
                raise ValueError("Fact logic changed during execution; retry")
            # All entry points use the same catalog lock before checking the version.
            spark.sql("CREATE NAMESPACE IF NOT EXISTS travel.gold_v2")
            if not spark.catalog.tableExists(table):
                spark.sql(ddl)
            if signature(spark.table(table).schema) != signature(schema):
                raise ValueError("Existing current fact has a different schema")
            before = snapshot(spark, table)
            old = summary(spark, table, before)
            if old.get("gold.input-version") == version:
                status = "skipped"
            else:
                if (
                    old.get("gold.as-of")
                    and datetime.fromisoformat(old["gold.as-of"]) > args.as_of
                ):
                    raise ValueError(
                        "An older run cannot replace a newer committed fact"
                    )
                writer = frame.coalesce(1).writeTo(table)
                for key, value in {
                    "gold.input-version": version,
                    "gold.input-pins": json.dumps(inputs, sort_keys=True),
                    "gold.quality": json.dumps(quality, sort_keys=True),
                    "gold.row-count": str(len(output)),
                    "gold.as-of": args.as_of.isoformat(),
                }.items():
                    writer = writer.option("snapshot-property." + key, value)
                writer.overwrite(F.lit(True))
                status = "written"
            after = snapshot(spark, table)
            committed = (
                spark.read.option("snapshot-id", after)
                .table(table)
                .select(schema.names)
            )
            if (
                committed.count() != len(output)
                or frame.exceptAll(committed).limit(1).count()
                or committed.exceptAll(frame).limit(1).count()
            ):
                raise ValueError(
                    "Fact post-commit verification differs; inspect before retry"
                )
            if status == "skipped" and before != after:
                raise ValueError("Skipped write unexpectedly changed the snapshot")
    else:
        after = None
    if status == "skipped":
        print("Thành công, không có dữ liệu mới được cập nhật", flush=True)
    return {
        "kind": kind,
        "target": table,
        "status": status,
        "row_count": len(output),
        "input_rows": len(rows),
        "rows_updated": len(output) if status == "written" else 0,
        "snapshot_id": after,
        "input_version": version,
        "input_pins": inputs,
        "quality": quality,
        "trino_verified": False,
    }


def input_snapshot(value):
    table, sid = value.split("=", 1)
    allowed = {"travel.silver_v2." + s for s in facts.SOURCES.values()} | {
        "travel.gold_v2." + s for s in ("province", "destination", "region")
    }
    if table not in allowed or not sid.isdigit() or not 0 < int(sid) < 2**63:
        raise argparse.ArgumentTypeError(
            "Expected an allowed table=positive_snapshot_id"
        )
    return table, int(sid)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", choices=facts.SOURCES, action="append")
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument(
        "--input-snapshot", type=input_snapshot, action="append", default=[]
    )
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    args.as_of = args.as_of or datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
    if args.as_of.utcoffset() is None:
        parser.error("--as-of must include a timezone")
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        reports = [load(spark, k, args) for k in args.table or facts.SOURCES]
        print(
            json.dumps(
                {
                    "reports": reports,
                    "row_counts": {r["target"]: r["row_count"] for r in reports},
                },
                default=str,
            ),
            flush=True,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
