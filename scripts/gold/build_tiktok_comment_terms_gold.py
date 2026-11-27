"""Build comment-term counts from pinned Silver; PLAN unless explicitly writing."""

import argparse
import hashlib
import json
import re
from collections import Counter, defaultdict
from importlib.metadata import version
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from scripts.gold.plan_tiktok_comment_terms import NEGATIONS, TABLE, extract_terms
from scripts.smoke.spark_iceberg_smoke import build_spark

TARGET = "travel.gold_v2.fact_tiktok_comment_term"


def digest(value):
    encoded = json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(",", ":"))
    return "sha256:" + hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-snapshot-id", required=True, type=int)
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument("--expected-build-id")
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    if not 0 < args.silver_snapshot_id <= 9223372036854775807:
        parser.error("Snapshot must be a positive BIGINT")

    root = Path(__file__).resolve().parents[2]
    processor_path = Path(__file__).with_name("plan_tiktok_comment_terms.py")
    processor_hash = hashlib.sha256(processor_path.read_bytes()).hexdigest()
    ddl_bytes = (root / "infra/spark/sql/gold_v2_tiktok_comment_terms.sql").read_bytes()
    ddl = ddl_bytes.decode("utf-8-sig")
    tokenizer_version = version("underthesea")
    inputs = {
        "source": TABLE,
        "silver_snapshot_id": str(args.silver_snapshot_id),
        "silver_build_id": args.silver_build_id,
        "processor_sha256": processor_hash,
        "builder_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "ddl_sha256": hashlib.sha256(ddl_bytes).hexdigest(),
        "tokenizer_version": tokenizer_version,
        "contract_version": "tiktok-comment-terms-gold-v1",
    }
    build_id = digest(inputs)
    if args.execute_writes and args.expected_build_id != build_id:
        raise ValueError("WRITE requires --expected-build-id from the current PLAN")

    spark = build_spark()
    try:
        match = re.search(r"fact_tiktok_comment_term\s*\((.*?)\)\s*USING", ddl, re.S)
        if not match:
            raise ValueError("Unexpected comment-term DDL")
        parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(match.group(1))
        schema = StructType.fromJson(json.loads(parsed.json()))

        source = (
            spark.read.option("snapshot-id", str(args.silver_snapshot_id)).table(TABLE)
            .where(F.col("silver_build_id") == args.silver_build_id)
            .select("comment_sk", "video_sk", "comment_text").collect()
        )
        if not source:
            raise ValueError("Pinned Silver build is empty")
        keys = [row["comment_sk"] for row in source]
        if any(not key for key in keys) or len(keys) != len(set(keys)):
            raise ValueError("Missing or duplicate comment keys")

        counts = Counter()
        videos = defaultdict(set)
        empty_comments = 0
        comments_with_terms = 0
        for row in source:
            if not row["video_sk"]:
                raise ValueError("Missing video key")
            text = row["comment_text"]
            if text is None or not text.strip():
                empty_comments += 1
                continue
            terms = extract_terms(text)
            comments_with_terms += bool(terms)
            counts.update(terms)
            for term in terms:
                videos[term].add(row["video_sk"])

        if not counts:
            raise ValueError("No terms extracted; refusing empty Gold build")
        total_videos = len({row["video_sk"] for row in source})
        records = []
        for term in sorted(counts):
            count, video_count = counts[term], len(videos[term])
            if not 0 < video_count <= count <= len(source) or video_count > total_videos:
                raise ValueError("Invalid term counts")
            records.append({
                "term_sk": digest(["tiktok_comment_term", term]),
                "gold_build_id": build_id,
                "term": term,
                "comment_count": count,
                "video_count": video_count,
                "total_comment_count": len(source),
                "cloud_eligible": term not in NEGATIONS,
                "silver_build_id": args.silver_build_id,
                "silver_snapshot_id": args.silver_snapshot_id,
                "processor_sha256": processor_hash,
                "tokenizer_version": tokenizer_version,
            })
        if len({row["term_sk"] for row in records}) != len(records):
            raise ValueError("Duplicate term keys")
        gold = spark.createDataFrame(records, schema=schema).cache()
        gold_count = gold.count()

        def signature(value):
            return [(field.name, field.dataType.simpleString(), field.nullable) for field in value]

        if spark.catalog.tableExists(TARGET) and signature(spark.table(TARGET).schema) != signature(schema):
            raise ValueError("Existing Gold schema differs; stopping without migration")

        def same(frame):
            frame = frame.select(*gold.columns)
            return (frame.count() == gold_count
                    and not frame.exceptAll(gold).limit(1).count()
                    and not gold.exceptAll(frame).limit(1).count())

        result = {"status": "plan_only", "snapshot_id": None, "spark_snapshot_verified": False}
        if args.execute_writes:
            spark.sql(ddl)
            existing = spark.table(TARGET).where(F.col("gold_build_id") == build_id)
            if existing.limit(1).count():
                if not same(existing):
                    raise ValueError("Existing build differs; refusing duplicate publication")
                result["status"] = "already_present"
            else:
                gold.writeTo(TARGET).append()
                result["status"] = "written"
            spark.catalog.refreshTable(TARGET)
            refs = spark.sql(f"SELECT snapshot_id FROM {TARGET}.refs WHERE name = 'main'").collect()
            if len(refs) != 1:
                raise ValueError("Cannot resolve committed snapshot")
            snapshot = int(refs[0]["snapshot_id"])
            committed = (spark.read.option("snapshot-id", str(snapshot)).table(TARGET)
                         .where(F.col("gold_build_id") == build_id))
            if not same(committed):
                raise ValueError("Snapshot verification failed; inspect before retry")
            result.update(snapshot_id=str(snapshot), spark_snapshot_verified=True)

        print(json.dumps({
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "writes_authorized": args.execute_writes,
            "target": TARGET,
            "gold_build_id": build_id,
            "build_inputs": inputs,
            "silver_comment_count": len(source),
            "silver_video_count": total_videos,
            "empty_comments": empty_comments,
            "comments_with_terms": comments_with_terms,
            "gold_rows": gold_count,
            "cloud_eligible_terms": sum(row["cloud_eligible"] for row in records),
            "gold_ddl_verified": True,
            "write_result": result,
            "trino_verified": False,
            "top_cloud_terms": sorted(
                [{key: row[key] for key in ("term", "comment_count", "video_count")}
                 for row in records if row["cloud_eligible"]],
                key=lambda row: (-row["comment_count"], row["term"]),
            )[:30],
            "note": "Frequency by distinct comment key, not sentiment. Identical text under different keys remains separate. Sequential reruns are idempotent; do not run concurrent writers.",
        }, ensure_ascii=True, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
