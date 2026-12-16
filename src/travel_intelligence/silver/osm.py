"""Normalize pinned OSM Bronze and atomically upsert the 14 business columns."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from io import BytesIO
from pathlib import Path

import pyarrow.parquet as pq

from travel_intelligence.ingestion.bronze_writer import BRONZE_SCHEMA
from travel_intelligence.ingestion.osm import (
    DEFAULT_RULES,
    ROOT,
    atomic_json,
    digest,
    extraction_identity,
    file_hash,
    load_rules,
    work_lock,
)
from travel_intelligence.silver.foundation import validate_bronze_manifest

TARGET = "travel.silver_v2.osm_place"
KEYS = ["osm_type", "osm_id"]
DDL = ROOT / "infra/spark/sql/silver_osm_place.sql"
NAME_POLICY = "coalesce-name-vi-en-v1"


def resolve_manifest(store, key, as_of, rules_path=DEFAULT_RULES):
    prefix = "bronze/_manifests/osm/"
    if key and (not key.startswith(prefix) or not key.endswith(".json")):
        raise ValueError("Expected an OSM Bronze manifest key")
    candidates = []
    keys = (
        [key]
        if key
        else [
            o.object_name
            for o in store.client.list_objects(
                store.bucket, prefix=prefix, recursive=True
            )
            if o.object_name.endswith(".json")
        ]
    )
    for candidate in keys:
        raw = store.get(candidate)
        if raw is None:
            raise ValueError("Missing OSM Bronze manifest")
        manifest = json.loads(raw)
        validate_bronze_manifest(manifest)
        if manifest["source_id"] != "osm" or manifest["record_type"] != "place":
            raise ValueError("Expected OSM place Bronze")
        if not key and manifest.get("extraction_version") != extraction_identity(
            {"input_sha256": manifest["input_sha256"]},
            rules_path,
        ):
            continue
        timestamp = datetime.fromisoformat(manifest["snapshot_at"])
        if (
            timestamp <= as_of
            and datetime.fromisoformat(manifest["ingested_at"]) <= as_of
        ):
            candidates.append((timestamp, candidate, raw, manifest))
    if not candidates:
        raise ValueError("Missing eligible OSM Bronze input for the run cutoff")
    _, key, raw, manifest = max(candidates, key=lambda item: (item[0], item[1]))
    manifest["manifest_key"] = key
    manifest["manifest_sha256"] = hashlib.sha256(raw).hexdigest()
    return manifest


def bronze_files(store, manifest, work):
    folder = work / "bronze" / manifest["batch_id"]
    folder.mkdir(parents=True, exist_ok=True)
    hashes, rows, files, indices = [], 0, [], 0
    if manifest.get("parquet_keys") != [s["key"] for s in manifest["shards"]]:
        raise ValueError("OSM shard manifest differs")
    ingest_day = datetime.fromisoformat(manifest["ingested_at"]).date()
    prefix = (
        f"bronze/osm/place/ingest_date={ingest_day}/batch_id={manifest['batch_id']}/"
    )
    for index, shard in enumerate(manifest["shards"]):
        key = shard["key"]
        if key != f"{prefix}part-{index:05d}.parquet":
            raise ValueError("OSM Bronze shard path differs")
        raw = store.get(key)
        if raw is None or hashlib.sha256(raw).hexdigest() != shard["sha256"]:
            raise ValueError("OSM Bronze shard missing or checksum differs")
        table = pq.read_table(BytesIO(raw))
        if table.schema != BRONZE_SCHEMA or len(table) != shard["row_count"]:
            raise ValueError("OSM Bronze schema/count differs")
        for batch in table.to_batches(max_chunksize=10_000):
            for row in batch.to_pylist():
                if (
                    row["source_id"] != "osm"
                    or row["record_type"] != "place"
                    or row["batch_id"] != manifest["batch_id"]
                    or row["source_row_index"] != indices
                    or hashlib.sha256(row["payload_json"].encode()).hexdigest()
                    != row["payload_hash"]
                ):
                    raise ValueError("OSM Bronze envelope/hash differs")
                hashes.append(row["payload_hash"])
                indices += 1
        path = folder / f"part-{index:05d}.parquet"
        if not path.exists() or file_hash(path) != shard["sha256"]:
            temp = path.with_suffix(".partial")
            temp.write_bytes(raw)
            temp.replace(path)
        files.append(str(path))
        rows += len(table)
    if hashes != manifest["payload_hashes"] or rows != manifest["row_count"]:
        raise ValueError("OSM Bronze manifest reconciliation failed")
    raw_receipt = store.get(manifest["raw_manifest_key"])
    if (
        raw_receipt is None
        or hashlib.sha256(raw_receipt).hexdigest() != manifest["raw_manifest_sha256"]
    ):
        raise ValueError("OSM raw snapshot receipt checksum differs")
    receipt = json.loads(raw_receipt)
    if (
        receipt["input_sha256"] != manifest["input_sha256"]
        or receipt["snapshot_at"] != manifest["snapshot_at"]
    ):
        raise ValueError("OSM raw snapshot lineage differs")
    return files


def build_inputs(manifest, rules_path):
    paths = [
        Path(__file__),
        DEFAULT_RULES if rules_path is None else rules_path,
        DDL,
        ROOT / "scripts/silver/load_osm_place.py",
    ]
    return {
        "contract_version": "osm-place-silver-v1",
        "bronze_manifest": manifest["manifest_key"],
        "bronze_manifest_sha256": manifest["manifest_sha256"],
        "bronze_shards": manifest["shards"],
        "sources": {
            p.relative_to(ROOT).as_posix()
            if p.is_relative_to(ROOT)
            else str(p): file_hash(p)
            for p in paths
        },
    }


def normalize(spark, files, rules, *, include_unnamed=False):
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    payload_schema = T.StructType(
        [
            T.StructField("osm_id", T.LongType()),
            T.StructField("osm_type", T.StringType()),
            T.StructField("latitude", T.DoubleType()),
            T.StructField("longitude", T.DoubleType()),
            T.StructField("geometry", T.StringType()),
            T.StructField("geometry_type", T.StringType()),
            T.StructField("tags", T.MapType(T.StringType(), T.StringType())),
            T.StructField("osm_updated_at", T.TimestampType()),
            T.StructField("collected_at", T.TimestampType()),
        ]
    )
    frame = (
        spark.read.parquet(*files)
        .select(
            F.from_json("payload_json", payload_schema).alias("p"),
        )
        .select("p.*")
    )
    category, subcategory = F.lit(None).cast("string"), F.lit(None).cast("string")
    tags = F.col("tags")
    for key in rules["excluded_keys"]:
        frame = frame.where(tags[key].isNull())
    for rule in reversed(rules["rules"]):
        value = tags[rule["key"]]
        matches = (
            value.isNotNull() if "*" in rule["values"] else value.isin(rule["values"])
        )
        matches = matches & ~value.isin(rules["ignored_values"])
        category = F.when(matches, F.lit(rule["category"])).otherwise(category)
        subcategory = F.when(matches, value).otherwise(subcategory)
    components = [
        F.concat_ws(" ", *[tags[key] for key in part])
        for part in rules["address_components"]
    ]
    address = F.when(tags["addr:full"].isNotNull(), tags["addr:full"]).otherwise(
        F.concat_ws(", ", *[F.when(F.length(c) > 0, c) for c in components]),
    )
    normalized = frame.select(
        "osm_id",
        "osm_type",
        F.coalesce(tags["name"], tags["name:vi"], tags["name:en"]).alias("name"),
        tags["name:vi"].alias("name_vi"),
        tags["name:en"].alias("name_en"),
        category.alias("category"),
        subcategory.alias("subcategory"),
        "latitude",
        "longitude",
        F.unbase64("geometry").alias("geometry"),
        F.when(F.length(address) > 0, address).alias("address"),
        "tags",
        "osm_updated_at",
        "collected_at",
    )
    return normalized if include_unnamed else normalized.where("name IS NOT NULL")


def validate_frame(frame, expected=None):
    from pyspark.sql import functions as F

    count = frame.count()
    if expected is not None and count != expected:
        raise ValueError("OSM normalized row count differs")
    if frame.select(*KEYS).distinct().count() != count:
        raise ValueError("Duplicate OSM identities")
    invalid = (
        F.col("osm_id").isNull()
        | F.col("name").isNull()
        | (F.col("osm_id") <= 0)
        | F.col("osm_type").isNull()
        | ~F.col("osm_type").isin("node", "way", "relation")
        | F.col("category").isNull()
        | ~F.col("category").isin("attraction", "accommodation", "food_and_drink")
        | F.col("collected_at").isNull()
        | (F.col("latitude").isNull() != F.col("longitude").isNull())
        | (F.col("geometry").isNull() != F.col("latitude").isNull())
        | ~F.col("latitude").between(-90, 90)
        | ~F.col("longitude").between(-180, 180)
    )
    if frame.where(invalid).limit(1).count():
        raise ValueError("Invalid OSM identity/category/timestamp/coordinate")
    return count


def prepare_silver(spark, store, manifest, work, rules_path=DEFAULT_RULES):
    inputs = build_inputs(manifest, rules_path)
    build_id = digest(inputs)
    folder = work / "silver" / build_id
    receipt_path = folder / "normalized.json"
    with work_lock(work, "normalization"):
        files = bronze_files(store, manifest, work)
        if receipt_path.exists():
            receipt = json.loads(receipt_path.read_text())
            for item in receipt["files"]:
                if file_hash(Path(item["path"])) != item["sha256"]:
                    raise ValueError("Normalized Parquet checksum differs")
            return {**receipt, "status": "already_present"}
        from pyspark.sql import functions as F

        raw = normalize(
            spark, files, load_rules(rules_path), include_unnamed=True
        ).cache()
        frame = raw.where("name IS NOT NULL").cache()
        try:
            stats = (
                raw.agg(
                    F.count("*").alias("input_row_count"),
                    F.coalesce(
                        F.sum(F.col("name").isNull().cast("long")), F.lit(0)
                    ).alias("rows_filtered_missing_name"),
                    F.coalesce(
                        F.sum(
                            (
                                F.col("tags")["name"].isNull()
                                & F.col("name").isNotNull()
                            ).cast("long")
                        ),
                        F.lit(0),
                    ).alias("rows_name_filled"),
                )
                .first()
                .asDict()
            )
            if stats["input_row_count"] != manifest["row_count"]:
                raise ValueError("OSM input count differs before name filtering")
            count = validate_frame(
                frame, stats["input_row_count"] - stats["rows_filtered_missing_name"]
            )
            path = folder / "parquet"
            frame.coalesce(2).write.mode("overwrite").parquet(str(path))
            if inputs != build_inputs(manifest, rules_path):
                raise ValueError("OSM Silver logic changed during normalization")
            receipt = {
                "silver_build_id": build_id,
                "build_inputs": inputs,
                "normalized_path": str(path),
                "row_count": count,
                "name_policy": NAME_POLICY,
                **stats,
                "files": [
                    {"path": str(p), "sha256": file_hash(p)}
                    for p in sorted(path.glob("*.parquet"))
                ],
            }
            atomic_json(receipt_path, receipt)
            return {**receipt, "status": "written"}
        finally:
            frame.unpersist()
            raw.unpersist()


def row_fingerprint(frame):
    from pyspark.sql import functions as F

    columns = [
        F.array_sort(F.map_entries("tags")).alias("tags") if c == "tags" else F.col(c)
        for c in frame.columns
        if c != "collected_at"
    ]
    return frame.withColumn(
        "_hash",
        F.sha2(
            F.to_json(
                F.struct(*columns),
                options={"ignoreNullFields": "false"},
            ),
            256,
        ),
    )


def current_snapshot(spark):
    rows = spark.sql(
        f"SELECT snapshot_id FROM {TARGET}.refs WHERE name='main'"
    ).collect()
    return str(rows[0].snapshot_id) if rows else None


def commit_silver(
    spark,
    incoming,
    manifest,
    receipt,
    *,
    fail_before_commit=False,
    fail_after_commit=False,
):
    from pyspark.sql import functions as F

    from scripts.silver.commit_weather import signature, table_write_lock

    build_id = receipt["silver_build_id"]
    with table_write_lock(spark, TARGET):
        spark.sql(DDL.read_text())
        spark.catalog.refreshTable(TARGET)
        before = current_snapshot(spark)
        target_schema = spark.table(TARGET).schema
        if [(n, t) for n, t, _ in signature(target_schema)] != [
            (n, t) for n, t, _ in signature(incoming.schema)
        ]:
            raise ValueError("Existing OSM schema differs from approved DDL")
        prior_summary = {}
        source_time = datetime.fromisoformat(manifest["snapshot_at"])
        watermark_time = None
        iceberg = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession,
            TARGET,
        )
        if before:
            prior_summary = dict(
                spark.table(f"{TARGET}.snapshots")
                .where(
                    F.col("snapshot_id") == int(before),
                )
                .select("summary")
                .first()
                .summary
            )
            if not prior_summary.get("osm.snapshot-at"):
                raise ValueError(
                    "Existing OSM snapshot has no verifiable source watermark"
                )
            watermark_time = datetime.fromisoformat(prior_summary["osm.snapshot-at"])
            watermark_sha = prior_summary["osm.raw-sha256"]
            processed_time = iceberg.properties().get("osm.last-processed-source-at")
            if (
                processed_time
                and datetime.fromisoformat(processed_time) >= watermark_time
            ):
                watermark_time = datetime.fromisoformat(processed_time)
                watermark_sha = iceberg.properties().get(
                    "osm.last-processed-raw-sha256"
                )
            if source_time < watermark_time:
                return {
                    "status": "skipped_older_snapshot",
                    "snapshot_id": before,
                    "rows_updated": 0,
                    "data_version": prior_summary["silver.build-id"],
                    "spark_snapshot_verified": True,
                }
            if (
                source_time == watermark_time
                and watermark_sha != manifest["input_sha256"]
            ):
                raise ValueError("Same OSM snapshot time has conflicting source bytes")
        original = (
            spark.read.option("snapshot-id", before).table(TARGET)
            if before
            else spark.table(TARGET)
        )
        effective_name = F.coalesce("name", "name_vi", "name_en")
        removed = original.where(effective_name.isNull()).count()
        filled = original.where(
            F.col("name").isNull() & effective_name.isNotNull()
        ).count()
        existing = original.where(effective_name.isNotNull()).withColumn(
            "name", effective_name
        )
        count = validate_frame(incoming, receipt["row_count"])
        if (
            before
            and prior_summary.get("silver.build-id") == build_id
            and not removed
            and not filled
        ):
            return {
                "status": "already_present",
                "snapshot_id": before,
                "rows_updated": 0,
                "rows_deleted": 0,
                "rows_name_filled": 0,
                "data_version": build_id,
                "spark_snapshot_verified": True,
            }
        left = row_fingerprint(incoming).alias("s")
        right = (
            row_fingerprint(existing)
            .select(*KEYS, "_hash", "osm_updated_at")
            .alias("t")
        )
        joined = left.join(right, KEYS, "left")
        differs = F.col("t._hash").isNull() | (F.col("s._hash") != F.col("t._hash"))
        fresh = (
            F.col("t.osm_updated_at").isNull()
            | F.col("s.osm_updated_at").isNull()
            | (F.col("s.osm_updated_at") >= F.col("t.osm_updated_at"))
        )
        changed = (
            joined.where(differs & fresh)
            .select(*[F.col("s." + c).alias(c) for c in incoming.columns])
            .cache()
        )
        try:
            updated = changed.count()
            if not updated and not removed and not filled:
                # Remember newer identical extracts without a data snapshot, so
                # an intermediate older extract cannot overwrite their result.
                if watermark_time is None or source_time > watermark_time:
                    (
                        iceberg.updateProperties()
                        .set("osm.last-processed-source-at", manifest["snapshot_at"])
                        .set("osm.last-processed-raw-sha256", manifest["input_sha256"])
                        .set(
                            "osm.last-processed-bronze-manifest",
                            manifest["manifest_key"],
                        )
                        .commit()
                    )
                return {
                    "status": "already_present",
                    "snapshot_id": before,
                    "rows_updated": 0,
                    "rows_deleted": 0,
                    "rows_name_filled": 0,
                    "data_version": prior_summary.get("silver.build-id", build_id),
                    "spark_snapshot_verified": True,
                }
            # Keyed upsert retains absent objects. A single DSv2 overwrite also
            # commits lineage atomically, without adding technical table columns.
            merged = (
                existing.join(changed.select(*KEYS), KEYS, "left_anti")
                .select(*incoming.columns)
                .unionByName(changed)
            )
            expected_count = (
                existing.count()
                + changed.join(existing.select(*KEYS), KEYS, "left_anti").count()
            )
            affected = (
                changed.select(*KEYS)
                .unionByName(original.where("name IS NULL").select(*KEYS))
                .distinct()
                .count()
            )
            if fail_before_commit:
                raise RuntimeError("Requested interruption before OSM Iceberg commit")
            if current_snapshot(spark) != before:
                raise ValueError("OSM main snapshot changed before commit")
            writer = merged.writeTo(TARGET).option("check-nullability", "false")
            properties = {
                "silver.build-id": build_id,
                "osm.snapshot-at": manifest["snapshot_at"],
                "osm.raw-sha256": manifest["input_sha256"],
                "osm.bronze-manifest": manifest["manifest_key"],
                "osm.bronze-manifest-sha256": manifest["manifest_sha256"],
                "osm.input-rows": str(receipt["input_row_count"]),
                "osm.output-rows": str(count),
                "osm.rows-filtered-missing-name": str(
                    receipt["rows_filtered_missing_name"]
                ),
                "osm.name-policy": NAME_POLICY,
                "osm.rows-deleted": str(removed),
                "osm.rows-name-filled": str(filled),
                "osm.rows-updated": str(affected),
            }
            for key, value in properties.items():
                writer = writer.option("snapshot-property." + key, value)
            if before:
                writer = writer.option("isolation-level", "serializable").option(
                    "validate-from-snapshot-id", before
                )
            writer.overwrite(F.lit(True))
            if fail_after_commit:
                raise RuntimeError("Requested interruption after OSM Iceberg commit")
            spark.catalog.refreshTable(TARGET)
            after = current_snapshot(spark)
            committed = spark.read.option("snapshot-id", after).table(TARGET)
            if after == before or committed.count() != expected_count:
                raise ValueError("OSM committed snapshot/count verification failed")
            if committed.select(*KEYS).distinct().count() != expected_count:
                raise ValueError("OSM committed snapshot contains duplicate identities")
            if committed.where("name IS NULL").limit(1).count():
                raise ValueError("OSM committed snapshot contains an unnamed place")
            coverage = row_fingerprint(committed).select(*KEYS, "_hash")
            if (
                row_fingerprint(changed)
                .select(*KEYS, "_hash")
                .exceptAll(coverage)
                .limit(1)
                .count()
            ):
                raise ValueError("OSM committed rows differ from the validated upsert")
            summary = dict(
                spark.table(f"{TARGET}.snapshots")
                .where(F.col("snapshot_id") == int(after))
                .first()
                .summary
            )
            if any(summary.get(k) != v for k, v in properties.items()):
                raise ValueError("OSM commit lineage verification failed")
            return {
                "status": "written",
                "snapshot_id": after,
                "rows_updated": affected,
                "rows_upserted": updated,
                "rows_deleted": removed,
                "rows_name_filled": filled,
                "data_version": build_id,
                "spark_snapshot_verified": True,
            }
        finally:
            changed.unpersist()
