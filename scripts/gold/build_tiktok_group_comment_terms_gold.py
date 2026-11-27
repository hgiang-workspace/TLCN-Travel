"""Build province/keyword comment terms; pinned inputs, PLAN by default."""

import argparse
import hashlib
import json
import re
from collections import Counter
from importlib.metadata import version
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from scripts.gold.plan_tiktok_comment_terms import NEGATIONS, TABLE
from scripts.gold.plan_tiktok_group_comment_terms import VIDEOS, aggregate_groups
from scripts.smoke.spark_iceberg_smoke import build_spark

TARGET = "travel.gold_v2.fact_tiktok_group_comment_term"


def digest(value):
    data = json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(",", ":"))
    return "sha256:" + hashlib.sha256(data.encode("utf-8")).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--video-snapshot-id", required=True, type=int)
    parser.add_argument("--comment-snapshot-id", required=True, type=int)
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument("--expected-build-id")
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    if any(not 0 < value <= 9223372036854775807 for value in (args.video_snapshot_id, args.comment_snapshot_id)):
        parser.error("Snapshots must be positive BIGINT values")

    directory = Path(__file__).resolve().parent
    ddl_path = directory.parents[1] / "infra/spark/sql/gold_v2_tiktok_group_comment_terms.sql"
    ddl_bytes = ddl_path.read_bytes()
    ddl = ddl_bytes.decode("utf-8-sig")
    processor_hash = hashlib.sha256((directory / "plan_tiktok_comment_terms.py").read_bytes()).hexdigest()
    tokenizer_version = version("underthesea")
    inputs = {
        "video_source": VIDEOS,
        "comment_source": TABLE,
        "video_snapshot_id": str(args.video_snapshot_id),
        "comment_snapshot_id": str(args.comment_snapshot_id),
        "silver_build_id": args.silver_build_id,
        "processor_sha256": processor_hash,
        "aggregation_sha256": hashlib.sha256((directory / "plan_tiktok_group_comment_terms.py").read_bytes()).hexdigest(),
        "builder_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "ddl_sha256": hashlib.sha256(ddl_bytes).hexdigest(),
        "tokenizer_version": tokenizer_version,
        "contract_version": "tiktok-group-comment-terms-v1",
        "empty_group_policy": "omit_term_rows_keep_silver_and_province_denominator_report_in_plan",
    }
    build_id = digest(inputs)
    if args.execute_writes and args.expected_build_id != build_id:
        raise ValueError("WRITE requires build ID from current PLAN")

    spark = build_spark()
    try:
        match = re.search(r"fact_tiktok_group_comment_term\s*\((.*?)\)\s*USING", ddl, re.S)
        if not match:
            raise ValueError("Unexpected group-term DDL")
        parsed = spark._jsparkSession.sessionState().sqlParser().parseTableSchema(match.group(1))
        schema = StructType.fromJson(json.loads(parsed.json()))
        video_rows = (
            spark.read.option("snapshot-id", str(args.video_snapshot_id)).table(VIDEOS)
            .where(F.col("silver_build_id") == args.silver_build_id)
            .select("video_sk", "keyword_mappings", "relevance_status", "content_url").collect()
        )
        comments = (
            spark.read.option("snapshot-id", str(args.comment_snapshot_id)).table(TABLE)
            .where(F.col("silver_build_id") == args.silver_build_id)
            .select("comment_sk", "video_sk", "comment_text").collect()
        )
        data = aggregate_groups(video_rows, comments, include_province=True)
        records = []
        scopes = Counter()
        materialized_scopes = Counter()
        summaries = []
        groups_without_terms = []
        comments_by_key = {row["comment_sk"]: row for row in comments}
        videos_by_key = {row["video_sk"]: row for row in video_rows}
        for group in sorted(data["group_comments"], key=lambda value: (value[0], value[1] or "", value[2] or "")):
            province, keyword_id, keyword = group
            scope = "province" if keyword_id is None else "keyword"
            group_id = digest([scope, province, keyword_id, keyword])
            total_comments = len(data["group_comments"][group])
            total_videos = len(data["group_videos"][group])
            group_terms = data["counts"][group]
            scopes[scope] += 1
            summary = {
                "group_id": group_id, "scope_type": scope,
                "target_province_raw": province, "keyword_id": keyword_id,
                "keyword_raw": keyword, "total_comment_count": total_comments,
                "total_video_count": total_videos, "term_count": len(group_terms),
            }
            summaries.append(summary)
            if not group_terms:
                examples = []
                for key in sorted(data["group_comments"][group])[:2]:
                    comment = comments_by_key[key]
                    examples.append({
                        "comment_sk": key,
                        "comment_text": comment["comment_text"],
                        "content_url": videos_by_key[comment["video_sk"]]["content_url"],
                    })
                groups_without_terms.append({**summary, "examples": examples})
                continue
            materialized_scopes[scope] += 1
            for term in sorted(group_terms):
                count = group_terms[term]
                video_count = len(data["term_videos"][(group, term)])
                examples = data["term_examples"][(group, term)]
                if not (0 < video_count <= count <= total_comments and video_count <= total_videos):
                    raise ValueError("Invalid group-term counts")
                if not 1 <= len(examples) <= min(2, count):
                    raise ValueError("Missing or invalid evidence sample")
                if len({item["comment_sk"] for item in examples}) != len(examples):
                    raise ValueError("Duplicate evidence comment keys")
                records.append({
                    "term_sk": digest([group_id, term]), "gold_build_id": build_id,
                    "group_id": group_id, "scope_type": scope,
                    "target_province_raw": province, "keyword_id": keyword_id,
                    "keyword_raw": keyword, "term": term,
                    "comment_count": count, "video_count": video_count,
                    "total_comment_count": total_comments, "total_video_count": total_videos,
                    "cloud_eligible": term not in NEGATIONS, "evidence_sample": examples,
                    "silver_build_id": args.silver_build_id,
                    "video_snapshot_id": args.video_snapshot_id,
                    "comment_snapshot_id": args.comment_snapshot_id,
                    "processor_sha256": processor_hash, "tokenizer_version": tokenizer_version,
                })
        if not records or len({row["term_sk"] for row in records}) != len(records):
            raise ValueError("Empty Gold or duplicate group-term keys")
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
                    raise ValueError("Existing build differs; refusing write")
                result["status"] = "already_present"
            else:
                gold.writeTo(TARGET).append()
                result["status"] = "written"
            spark.catalog.refreshTable(TARGET)
            refs = spark.sql(f"SELECT snapshot_id FROM {TARGET}.refs WHERE name = 'main'").collect()
            if len(refs) != 1:
                raise ValueError("Cannot resolve Gold snapshot")
            snapshot = int(refs[0]["snapshot_id"])
            committed = (spark.read.option("snapshot-id", str(snapshot)).table(TARGET)
                         .where(F.col("gold_build_id") == build_id))
            if not same(committed):
                raise ValueError("Snapshot verification failed; inspect before retry")
            result.update(snapshot_id=str(snapshot), spark_snapshot_verified=True)

        print(json.dumps({
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "writes_authorized": args.execute_writes, "target": TARGET,
            "gold_build_id": build_id, "build_inputs": inputs,
            "source_video_count": len(video_rows), "source_comment_count": len(comments),
            "gold_rows": gold_count, "group_counts": dict(scopes),
            "groups_with_terms": dict(materialized_scopes),
            "groups_without_terms": groups_without_terms,
            "ready_for_write": True,
            "empty_group_policy": inputs["empty_group_policy"],
            "comments_without_usable_mapping": data["ungrouped_comments"],
            "incomplete_mapping_links": data["missing_mapping_links"],
            "duplicate_mapping_links_removed": data["duplicate_links_removed"],
            "gold_ddl_verified": True, "write_result": result,
            "groups": summaries, "trino_verified": False,
            "scope": "all_video_relevance_labels; search_target_not_verified_video_location",
            "note": "Province counts deduplicate comment keys across keyword memberships. Evidence is a deterministic sample of at most two comments, not all matching comments. Sequential reruns are idempotent; no concurrent writers. Old Gold/API pins unchanged.",
        }, ensure_ascii=True, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
