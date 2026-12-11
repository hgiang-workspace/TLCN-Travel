import argparse
import hashlib
import json
import os
import re
from collections import Counter
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

from minio import Minio

from scripts.silver.commit_weather import (
    VIETNAM,
    bronze_manifest_keys,
    signature,
    write_verified,
)
from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.ingestion.bronze_read import (
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.ingestion.tripadvisor import payload_hash
from travel_intelligence.silver.normalization import _id
from travel_intelligence.silver.weather import digest

ROOT = Path(__file__).resolve().parents[2]
DDL = ROOT / "infra/spark/sql/tiktok_review_silver.sql"
RECORD_TYPES = ("reviewed_video_snapshot", "reviewed_video_v1")
VIDEO_TABLE = "tiktok_video_reviewed"
COMMENT_TABLE = "tiktok_comment_reviewed"


def utc_timestamp(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise ValueError(f"Timestamp thieu mui gio: {value}")
    return parsed.astimezone(timezone.utc).replace(tzinfo=None)


def map_rows(records, build_id, pin):
    video_rows = []
    comment_rows = []
    video_keys = set()
    observation_ids = set()
    comment_keys = set()
    label_counts = Counter()
    mapping_count = 0

    for row in records:
        if row["record_type"] not in RECORD_TYPES:
            raise ValueError("Expected reviewed TikTok records")
        snapshot = row["record_type"] == "reviewed_video_snapshot"

        payload = json.loads(row["payload_json"])
        if payload_hash(payload) != row["payload_hash"]:
            raise ValueError("Payload hash khong khop")

        video = payload["video"]
        platform = video["platform"]
        source_id = video["video_id"]
        identity = (platform, source_id)

        if identity in video_keys:
            raise ValueError(f"Trung video: {identity}")
        video_keys.add(identity)

        video_sk = _id(
            "tiktok-video-silver-v1",
            build_id,
            platform,
            source_id,
        )

        lineage = {
            "silver_build_id": build_id,
            "bronze_source_record_id": row["source_record_id"],
            "bronze_source_row_index": row["source_row_index"],
            "bronze_batch_id": row["batch_id"],
            "bronze_manifest_key": pin.manifest_key,
            "bronze_manifest_sha256": pin.manifest_sha256,
            "bronze_parquet_key": row["bronze_object_uri"].removeprefix("s3://"),
            "bronze_parquet_sha256": row["bronze_object_sha256"],
        }

        observations = []
        local_observation_ids = set()

        for item in ([video] if snapshot else payload["observations"]):
            oid = item["observation_id"]
            if not isinstance(oid, str) or not oid or oid in observation_ids:
                raise ValueError("Missing or duplicate TikTok observation ID")
            if (item["platform"], item["video_id"]) != identity:
                raise ValueError("Observation noi sai video")

            observation_ids.add(oid)
            local_observation_ids.add(oid)

            for field in (
                "like_count", "comment_count", "share_count", "view_count"
            ):
                value = item.get(field)
                if value is not None and (
                    type(value) is not int or value < 0
                ):
                    raise ValueError(f"Counter sai: {oid}, {field}")

            observations.append({
                "observation_id": oid,
                "source_batch_id": item["batch_id"],
                "observed_at_utc": utc_timestamp(item["observed_at"]),
                "observed_at_raw": item["observed_at"],
                "crawl_time_raw": item.get("crawl_time"),
                "like_count": item.get("like_count"),
                "reported_comment_count": item.get("comment_count"),
                "share_count": item.get("share_count"),
                "view_count": item.get("view_count"),
                "count_text_raw_json": json.dumps(
                    item.get("count_text_raw"),
                    ensure_ascii=False,
                    sort_keys=True,
                ),
                "quality_codes": item.get("quality_codes", []),
                "collected_comment_count": item.get(
                    "collected_comment_count"
                ),
                "comment_collection_status": item.get(
                    "comment_collection_status"
                ),
                "comments_completed_at_raw": item.get(
                    "comments_completed_at"
                ),
            })

        if not observations:
            raise ValueError("Video khong co observation")

        mappings = []
        keyword_ids = set()

        for item in payload["associations"]:
            if (item["platform"], item["video_id"]) != identity:
                raise ValueError("Keyword noi sai video")

            kid = item["keyword_id"]
            evidence = set(item["observation_ids"])

            if kid in keyword_ids:
                raise ValueError("Trung keyword trong video")
            # The cleaned snapshot retains reference IDs from earlier observations.
            if (
                not evidence
                or any(not isinstance(oid, str) or not oid for oid in evidence)
                or not snapshot and not evidence <= local_observation_ids
            ):
                raise ValueError("Keyword co lineage khong hop le")
            if item["province_role"] != (
                "search_target_not_verified_video_location"
            ):
                raise ValueError("Sai vai tro tinh muc tieu")

            keyword_ids.add(kid)
            mappings.append({
                "keyword_id": kid,
                "keyword_raw": item["keyword"],
                "target_province_raw": item["province"],
                "province_role": item["province_role"],
                "evidence_observation_ids": sorted(evidence),
            })

        if not mappings:
            raise ValueError("Video khong co keyword mapping")

        mapping_count += len(mappings)
        label = video["relevance_status"]

        if label not in {
            "relevant", "irrelevant", "uncertain", "unreviewed"
        }:
            raise ValueError("Nhan relevance khong hop le")
        if video["source_video_verified"] is not False:
            raise ValueError("Chua duoc coi video la da xac minh")

        label_counts[label] += 1

        video_rows.append({
            "video_sk": video_sk,
            "platform": platform,
            "source_video_id": source_id,
            "content_url": video["video_url"],
            "description": video.get("description"),
            "author_raw": video.get("author"),
            "hashtags": video.get("hashtags"),
            "posted_date_raw": video.get("posted_date_raw"),
            "relevance_status": label,
            "review_basis": video["review_basis"],
            "review_note": video.get("review_note"),
            "source_video_verified": False,
            "keyword_mappings": sorted(
                mappings, key=lambda item: item["keyword_id"]
            ),
            "observations": sorted(
                observations, key=lambda item: item["observation_id"]
            ),
            **lineage,
        })

        for item in payload["comments"]:
            if (item["platform"], item["video_id"]) != identity:
                raise ValueError("Comment noi sai video")

            key = (platform, source_id, item["comment_key"])
            evidence = set(item["observation_ids"])

            if key in comment_keys:
                raise ValueError("Trung comment")
            if (
                not evidence
                or any(not isinstance(oid, str) or not oid for oid in evidence)
                or not snapshot and not evidence <= local_observation_ids
            ):
                raise ValueError("Comment co lineage khong hop le")
            if not isinstance(item.get("text"), str) or not item["text"].strip():
                raise ValueError("Comment rong")

            comment_keys.add(key)
            source_comment_id = item.get("source_comment_id")

            comment_rows.append({
                "comment_sk": _id(
                    "tiktok-comment-silver-v1", build_id, *key
                ),
                "video_sk": video_sk,
                "platform": platform,
                "source_video_id": source_id,
                "comment_key": item["comment_key"],
                "source_comment_id_raw": (
                    str(source_comment_id)
                    if source_comment_id is not None else None
                ),
                "author_raw": item.get("author"),
                "comment_text": item["text"],
                "dedup_basis": item["dedup_basis"],
                "evidence_observation_ids": sorted(evidence),
                **lineage,
            })

    if not video_rows or not comment_rows:
        raise ValueError("Expected TikTok video and comment rows")
    return {VIDEO_TABLE: video_rows, COMMENT_TABLE: comment_rows}, {
        "observations": len(observation_ids),
        "keyword_mappings": mapping_count,
        "relevance_counts": dict(label_counts),
    }


def main():
    from pyspark.sql.types import StructType

    parser = argparse.ArgumentParser(description="Load reviewed TikTok Silver tables")
    parser.add_argument("--manifest-key", action="append", default=[])
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
    args = parser.parse_args()
    as_of = args.as_of or datetime.now(VIETNAM)
    if as_of.utcoffset() is None:
        parser.error("--as-of must include a UTC offset")

    client = Minio(
        os.environ.get("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    bucket = os.environ.get("BRONZE_BUCKET") or os.environ.get("S3_BUCKET", "travel-lakehouse")
    store = MinioObjectStore(client, bucket)
    prefix = "bronze/_manifests/tiktok/"
    keys = args.manifest_key or bronze_manifest_keys(
        store, client.list_objects(bucket, prefix=prefix, recursive=True),
        "tiktok", ("reviewed_video_snapshot",), as_of, "latest",
    )
    if len(keys) != 1 or not keys[0].startswith(prefix) or not keys[0].endswith(".json"):
        parser.error("Expected one TikTok Bronze manifest key")
    pins = pin_bronze_objects(store, keys)
    reader = BronzeSnapshotReader(store, allowed_sources=("tiktok",))
    sources = (DDL, Path(__file__).resolve(), ROOT / "scripts/silver/commit_weather.py")

    def code_hashes():
        return {
            path.relative_to(ROOT).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sources
        }

    hashes = code_hashes()
    build_id = digest({
        "contract_version": "tiktok-reviewed-silver-v2",
        "bronze_pins": [asdict(pin) for pin in pins],
        "sources": hashes,
    })
    if args.expected_build_id is not None and args.expected_build_id != build_id:
        raise ValueError("Silver build ID differs from expected build")
    rows, counts_metadata = map_rows(reader.records(pins), build_id, pins[0])
    ddl_text = DDL.read_text(encoding="utf-8-sig")
    statements = {
        match["name"]: (match[0], match["columns"])
        for match in re.finditer(
            r"CREATE\s+TABLE\s+travel\.silver_v2\."
            r"(?P<name>\w+)\s*\((?P<columns>.*?)\)\s*USING\s+iceberg",
            ddl_text, flags=re.IGNORECASE | re.DOTALL,
        )
    }
    if statements.keys() != rows.keys():
        raise ValueError("Expected DDL for both reviewed TikTok tables")
    spark = build_spark()
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.sparkContext.setLogLevel("WARN")
        frames = {}
        counts = {}
        for name, records in rows.items():
            target = f"travel.silver_v2.{name}"
            _, columns = statements[name]
            parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(columns)
            schema = StructType.fromJson(json.loads(parsed.json()))
            partitions = max(1, (len(records) + 1999) // 2000)
            frame = spark.createDataFrame(
                spark.sparkContext.parallelize(records, partitions), schema,
            ).cache()
            counts[name] = frame.count()
            if counts[name] != len(records):
                raise ValueError(f"TikTok row count mismatch for {name}")
            if spark.catalog.tableExists(target):
                if signature(spark.table(target).schema) != signature(frame.schema):
                    raise ValueError(f"Existing {target} schema differs")
            frames[name] = frame

        writes = {}
        if args.execute_writes:
            if code_hashes() != hashes:
                raise ValueError("TikTok Silver code or DDL changed before write")
            reader.verify(pins)
            for name, frame in frames.items():
                target = f"travel.silver_v2.{name}"
                writes[name] = write_verified(
                    spark, frame, statements[name][0], build_id, counts[name],
                    target=target,
                )
        print(json.dumps({
            "silver_build_id": build_id,
            "row_counts": counts,
            "write_results": writes,
            "manifest_keys": keys,
            **counts_metadata,
        }), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
