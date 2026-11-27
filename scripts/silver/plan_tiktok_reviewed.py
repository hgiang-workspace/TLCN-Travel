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

from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.ingestion.bronze_read import (
    BronzeSnapshotReader,
    pin_bronze_objects,
)
from travel_intelligence.ingestion.bronze_writer import MinioObjectStore
from travel_intelligence.ingestion.tripadvisor import payload_hash
from travel_intelligence.silver.normalization import _id

ROOT = Path(__file__).resolve().parents[2]
DDL = ROOT / "infra/spark/sql/tiktok_review_silver.sql"


def utc_timestamp(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise ValueError(f"Timestamp thieu mui gio: {value}")
    return parsed.astimezone(timezone.utc).replace(tzinfo=None)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest-key", required=True)
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
    args = parser.parse_args()

    if args.execute_writes and not args.expected_build_id:
        parser.error("Ghi Silver can --expected-build-id tu PLAN")

    client = Minio(
        "minio:9000",
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    store = MinioObjectStore(
        client,
        os.environ.get("S3_BUCKET", "travel-lakehouse"),
    )

    pins = pin_bronze_objects(store, [args.manifest_key])
    reader = BronzeSnapshotReader(store, allowed_sources=("tiktok",))

    # Đọc hết để hoàn thành kiểm tra manifest và số dòng.
    records = list(reader.records(pins))
    ddl_text = DDL.read_text(encoding="utf-8-sig")

    build_id = _id(
        "tiktok-reviewed-silver-v1",
        hashlib.sha256(ddl_text.encode()).hexdigest(),
        json.dumps([asdict(pin) for pin in pins], sort_keys=True),
    )

    video_rows = []
    comment_rows = []
    video_keys = set()
    observation_ids = set()
    comment_keys = set()
    label_counts = Counter()
    mapping_count = 0

    for row in records:
        if row["record_type"] != "reviewed_video_v1":
            raise ValueError("Sai Bronze record_type")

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
            "bronze_manifest_key": pins[0].manifest_key,
            "bronze_manifest_sha256": pins[0].manifest_sha256,
            "bronze_parquet_key": pins[0].parquet_key,
            "bronze_parquet_sha256": pins[0].parquet_sha256,
        }

        observations = []
        local_observation_ids = set()

        for item in payload["observations"]:
            oid = item["observation_id"]
            if oid in observation_ids:
                raise ValueError(f"Trung observation: {oid}")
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
            if not evidence or not evidence <= local_observation_ids:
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
            if not evidence or not evidence <= local_observation_ids:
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

    schemas = dict(re.findall(
        r"CREATE\s+TABLE\s+travel\.silver_v2\."
        r"(tiktok_video|tiktok_comment)\s*\((.*?)\)\s*USING\s+iceberg",
        ddl_text,
        flags=re.IGNORECASE | re.DOTALL,
    ))

    if set(schemas) != {"tiktok_video", "tiktok_comment"}:
        raise ValueError("DDL phai chua dung hai bang TikTok moi")

    spark = build_spark()
    attempted = []
    committed = {}

    report = {
        "mode": "WRITE" if args.execute_writes else "PLAN",
        "writes_authorized": args.execute_writes,
        "silver_build_id": build_id,
        "bronze_pins": [asdict(pin) for pin in pins],
        "observations": len(observation_ids),
        "keyword_mappings": mapping_count,
        "relevance_counts": dict(label_counts),
    }

    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.sparkContext.setLogLevel("WARN")

        frames = {}
        counts = {}

        for name, rows in (
            ("tiktok_video", video_rows),
            ("tiktok_comment", comment_rows),
        ):
            frame = spark.createDataFrame(rows, schema=schemas[name])
            counts[name] = frame.count()

            if counts[name] != len(rows):
                raise ValueError(f"DataFrame count sai: {name}")

            frames[name] = frame

        report["row_counts"] = counts

        if args.execute_writes:
            if build_id != args.expected_build_id:
                raise ValueError(
                    "Build khac PLAN; dung va chay PLAN lai"
                )

            # Kiểm tra cả hai đích trước khi ghi bất kỳ bảng nào.
            for name in frames:
                table = f"travel.silver_v2.{name}"
                if spark.catalog.tableExists(table):
                    raise RuntimeError(
                        f"{table} da ton tai. "
                        "Dung de tranh ghi de hoặc tao trung."
                    )

            # Xác nhận Bronze vẫn khớp các hash đã đọc.
            reader.verify(pins)

            for name, frame in frames.items():
                table = f"travel.silver_v2.{name}"
                attempted.append(table)

                # INITIAL only: tạo bảng cùng dữ liệu.
                # Không overwrite và không append vào bảng cũ.
                frame.writeTo(table).using("iceberg").create()

                refs = spark.sql(
                    f"SELECT snapshot_id FROM {table}.refs "
                    "WHERE name = 'main'"
                ).collect()

                if len(refs) != 1 or refs[0]["snapshot_id"] is None:
                    raise RuntimeError(
                        f"Khong xac dinh duoc snapshot: {table}"
                    )

                snapshot_id = int(refs[0]["snapshot_id"])
                committed[table] = snapshot_id

                actual_count = (
                    spark.read.format("iceberg")
                    .option("snapshot-id", str(snapshot_id))
                    .load(table)
                    .count()
                )

                if actual_count != counts[name]:
                    raise RuntimeError(
                        f"Snapshot count khong khop: {table}"
                    )

            report["status"] = "written_and_spark_verified"
            report["silver_snapshots"] = committed
            report["api_pins_changed"] = False
            report["trino_verified"] = False

        print(json.dumps(report, indent=2))

    except Exception:
        if args.execute_writes:
            print(json.dumps({
                "status": "failed_or_partial",
                "silver_build_id": build_id,
                "attempted_tables": attempted,
                "observed_snapshots": committed,
                "instruction": (
                    "Dung lai, khong xoa bang va khong tu chay ghi lai"
                ),
            }, indent=2))
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
