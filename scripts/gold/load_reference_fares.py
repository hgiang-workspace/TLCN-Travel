"""Append the reviewed VeXeRe price batch once, without publishing a new UI pin."""

import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PUBLIC = ROOT / "frontend/public"
FACT = "travel.gold_candidate_conformed_v5.fact_transport_offer_snapshot"
SILVER = "travel.silver_v2.vexere_reference_fare"
BATCH = "b238ad01ba5a48b0e0949e89d37ecf347fd0306352c33574feea1aaf60e57e92"


def digest(value: str) -> str:
    return "sha256:" + hashlib.sha256(value.encode()).hexdigest()


def read_rows() -> list[dict]:
    raw = (PUBLIC / "vexere_fares.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != BATCH:
        raise ValueError("Unreviewed price batch")
    snapshot = json.loads(raw)
    origin = "Hồ Chí Minh"
    keys = ("mode", "destination", "operator", "url")
    directory = {
        tuple(item[k] for k in keys)
        for name in ("bus", "rail_air")
        for item in json.loads((PUBLIC / f"vexere_{name}.json").read_bytes())["items"]
        if item["origin"] == origin
    }
    rows = []
    seen = set()
    for i, fare in enumerate(snapshot["fares"]):
        key = tuple(fare[k] for k in keys)
        if (
            key not in directory
            or key in seen
            or not all(key)
            or not fare["url"].startswith("https://vexere.com/")
            or type(fare["price_vnd"]) is not int
            or fare["price_vnd"] <= 0
        ):
            raise ValueError(f"Invalid price occurrence {i}")
        seen.add(key)
        rows.append(
            dict(
                fare,
                origin=origin,
                checked_at=snapshot["checked_at"],
                batch_id=BATCH,
                record_id=digest(f"vexere:{BATCH}:{i}"),
            )
        )
    if len(rows) != 146:
        raise ValueError("Incomplete price batch")
    return rows


def bronze(rows: list[dict]) -> list[dict]:
    import pyarrow as pa
    import pyarrow.fs as fs
    import pyarrow.parquet as pq

    store = fs.S3FileSystem(
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        endpoint_override="minio:9000",
        scheme="http",
        region="us-east-1",
    )
    path = f"travel-lakehouse/bronze/vexere/reference_fares/{BATCH}/fares.parquet"
    if store.get_file_info(path).type == fs.FileType.NotFound:
        pq.write_table(pa.Table.from_pylist(rows), path, filesystem=store)
    saved = pq.read_table(path, filesystem=store).to_pylist()
    if saved != rows:
        raise ValueError("Bronze batch mismatch")
    return saved


def load(spark) -> None:
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    spark.sparkContext.setLogLevel("ERROR")
    manifest = json.loads((ROOT / "configs/serving/five_fact_charts.json").read_bytes())
    release = digest("gold-conformed-b2b-v5:reference_fare:" + BATCH)
    base = spark.table(FACT).where(f"release_id = '{manifest['release_id']}'")
    (source,) = base.select("source_sk").distinct().collect()
    if base.count() != 338 or base.where("duration_min IS NULL").count():
        raise ValueError("Unexpected original offers")
    rows = bronze(read_rows())
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER} (
        mode STRING, destination STRING, operator STRING, url STRING, price_vnd BIGINT,
        origin STRING, checked_at TIMESTAMP, batch_id STRING, record_id STRING
    ) USING iceberg PARTITIONED BY (batch_id)""")
    for row in rows:
        row["checked_at"] = datetime.fromisoformat(row["checked_at"])
    frame = spark.createDataFrame(rows, spark.table(SILVER).schema)
    if not spark.table(SILVER).where(f"batch_id = '{BATCH}'").count():
        frame.coalesce(1).writeTo(SILVER).append()
    saved = spark.table(SILVER).where(f"batch_id = '{BATCH}'")
    if saved.count() != 146 or frame.exceptAll(saved).count():
        raise ValueError("Silver verification failed")
    now = datetime.now(timezone.utc)
    offers = []
    for r in saved.collect():
        offers.append(
            dict(
                transport_offer_sk=digest("transport_offer:" + r.record_id),
                source_sk=source.source_sk,
                source_offer_id=r.record_id,
                requested_origin_raw=r.origin,
                requested_destination_raw=r.destination,
                transport_type=r.mode,
                observed_date_sk=int(r.checked_at.strftime("%Y%m%d")),
                observed_at_utc=r.checked_at,
                operator_name_raw=r.operator,
                price_vnd=Decimal(r.price_vnd),
                route_screening_status="reference_fare",
                route_screening_method="exact_directory_match",
                origin_mapping_status="unresolved",
                destination_mapping_status="unresolved",
                time_basis="collection_time_only",
                source_record_sk=r.record_id,
                source_url=r.url,
                release_id=release,
                gold_run_id=release,
                contract_version="gold-conformed-b2b-v5",
                config_fingerprint=digest("vexere:reference_fare:v1"),
                source_release_id="sha256:" + BATCH,
                built_at=now,
            )
        )
    if not spark.table(FACT).schema["duration_min"].nullable:
        spark.sql(f"ALTER TABLE {FACT} ALTER COLUMN duration_min DROP NOT NULL")
    gold = spark.createDataFrame(offers, spark.table(FACT).schema)
    condition = f"release_id = '{release}'"
    if not spark.table(FACT).where(condition).count():
        gold.coalesce(1).writeTo(FACT).append()
    actual = spark.table(FACT).where(condition)
    if (
        actual.count() != 146
        or gold.drop("built_at").exceptAll(actual.drop("built_at")).count()
    ):
        raise ValueError("Gold verification failed")
    print("Verified reference release", release)
    for name in (SILVER, FACT):
        print(
            name,
            spark.sql(
                f"SELECT snapshot_id FROM {name}.history "
                "ORDER BY made_current_at DESC LIMIT 1"
            ).first(),
        )


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    from scripts.smoke.spark_iceberg_smoke import build_spark

    session = build_spark()
    try:
        load(session)
    finally:
        session.stop()
