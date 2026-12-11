"""PLAN/guarded append of term-by-video evidence; old releases remain untouched."""

import argparse
import hashlib
import json
import re
from collections import Counter
from importlib.metadata import version
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from scripts.gold.plan_tiktok_comment_terms import NEGATIONS, TABLE, extract_terms
from scripts.gold.plan_tiktok_group_comment_terms import VIDEOS, aggregate_groups
from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.gold.comment_explorer import digest, project_term_videos

TARGET = "travel.gold_v2.tiktok_term_explorer"
SOURCE = "travel.gold_v2.fact_tiktok_group_comment_term"
ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source-report", default="artifacts/tiktok-group-terms-gold-write.json"
    )
    parser.add_argument("--expected-build-id")
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()
    report = json.loads(Path(args.source_report).read_text(encoding="utf-8-sig"))
    source = report["build_inputs"]
    if not report["write_result"]["spark_snapshot_verified"]:
        raise ValueError("Source report is not verified")
    for filename, key in [
        ("plan_tiktok_comment_terms.py", "processor_sha256"),
        ("plan_tiktok_group_comment_terms.py", "aggregation_sha256"),
    ]:
        actual = hashlib.sha256(
            (ROOT / "scripts/gold" / filename).read_bytes()
        ).hexdigest()
        if actual != source[key]:
            raise ValueError("Pinned term extraction/membership recipe changed")
    if version("underthesea") != source["tokenizer_version"]:
        raise ValueError("Tokenizer does not match the source release")
    rules_path = ROOT / "configs/models/comment_topics_v1.json"
    rules = json.loads(rules_path.read_text(encoding="utf-8"))
    ddl_path = ROOT / "infra/spark/sql/gold_v2_tiktok_term_explorer.sql"
    ddl = ddl_path.read_text(encoding="utf-8")
    inputs = {
        "source_group_build_id": report["gold_build_id"],
        "source_group_snapshot_id": report["write_result"]["snapshot_id"],
        "silver_build_id": source["silver_build_id"],
        "video_snapshot_id": source["video_snapshot_id"],
        "comment_snapshot_id": source["comment_snapshot_id"],
        "topic_version": rules["version"],
        "rules_sha256": hashlib.sha256(rules_path.read_bytes()).hexdigest(),
        "processor_sha256": source["processor_sha256"],
        "aggregation_sha256": source["aggregation_sha256"],
        "tokenizer_version": version("underthesea"),
        "builder_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "projection_sha256": hashlib.sha256(
            (ROOT / "src/travel_intelligence/gold/comment_explorer.py").read_bytes()
        ).hexdigest(),
        "ddl_sha256": hashlib.sha256(ddl_path.read_bytes()).hexdigest(),
    }
    build = digest(inputs)
    if args.execute_writes and args.expected_build_id != build:
        raise ValueError("WRITE requires the current PLAN build ID")
    spark = build_spark()
    try:
        videos = [
            r.asDict(recursive=True)
            for r in spark.read.option("snapshot-id", source["video_snapshot_id"])
            .table(VIDEOS)
            .where(F.col("silver_build_id") == source["silver_build_id"])
            .select("video_sk", "keyword_mappings", "relevance_status", "content_url")
            .collect()
        ]
        comments = [
            r.asDict()
            for r in spark.read.option("snapshot-id", source["comment_snapshot_id"])
            .table(TABLE)
            .where(F.col("silver_build_id") == source["silver_build_id"])
            .select("comment_sk", "video_sk", "comment_text")
            .collect()
        ]
        grouped = aggregate_groups(videos, comments, include_province=True)
        rows = project_term_videos(
            videos, comments, grouped, extract_terms, rules, NEGATIONS
        )
        sums, video_counts = Counter(), Counter()
        keys = set()
        for row in rows:
            key = (row["group_id"], row["term_sk"])
            video_key = (*key, row["video_sk"])
            if video_key in keys:
                raise ValueError("Duplicate group-term-video key")
            keys.add(video_key)
            sums[key] += row["comment_count"]
            video_counts[key] += 1
        old_rows = (
            spark.read.option("snapshot-id", inputs["source_group_snapshot_id"])
            .table(SOURCE)
            .where(F.col("gold_build_id") == inputs["source_group_build_id"])
            .select("group_id", "term_sk", "comment_count", "video_count")
            .collect()
        )
        if len(old_rows) != len(sums) or not old_rows:
            raise ValueError("Group-term membership differs from source Gold")
        for row in old_rows:
            key = (row["group_id"], row["term_sk"])
            if (sums[key], video_counts[key]) != (
                row["comment_count"],
                row["video_count"],
            ):
                raise ValueError("Group-term count reconciliation failed")
        for row in rows:
            row.update(
                {
                    "gold_build_id": build,
                    **{
                        key: inputs[key]
                        for key in (
                            "source_group_build_id",
                            "source_group_snapshot_id",
                            "silver_build_id",
                            "video_snapshot_id",
                            "comment_snapshot_id",
                            "topic_version",
                        )
                    },
                }
            )
        match = re.search(r"tiktok_term_explorer\s*\((.*?)\)\s*USING", ddl, re.S)
        parsed = (
            spark._jsparkSession.sessionState()
            .sqlParser()
            .parseTableSchema(match.group(1))
        )
        schema = StructType.fromJson(json.loads(parsed.json()))
        frame = spark.createDataFrame(rows, schema=schema).cache()
        count = frame.count()

        def signature(schema):
            return [(f.name, f.dataType.simpleString(), f.nullable) for f in schema]

        if spark.catalog.tableExists(TARGET) and signature(
            spark.table(TARGET).schema
        ) != signature(schema):
            raise ValueError("Existing schema differs; refusing migration")

        def same(other):
            other = other.select(*frame.columns)
            return (
                other.count() == count
                and not other.exceptAll(frame).limit(1).count()
                and not frame.exceptAll(other).limit(1).count()
            )

        result = {
            "status": "plan_only",
            "snapshot_id": None,
            "spark_snapshot_verified": False,
        }
        if args.execute_writes:
            spark.sql(ddl)
            existing = spark.table(TARGET).where(F.col("gold_build_id") == build)
            if existing.limit(1).count():
                if not same(existing):
                    raise ValueError("Existing build payload differs")
                result["status"] = "already_present"
            else:
                frame.writeTo(TARGET).append()
                result["status"] = "written"
            spark.catalog.refreshTable(TARGET)
            pin = spark.sql(
                f"SELECT snapshot_id FROM {TARGET}.refs WHERE name='main'"
            ).first()[0]
            readback = (
                spark.read.option("snapshot-id", str(pin))
                .table(TARGET)
                .where(F.col("gold_build_id") == build)
            )
            if not same(readback):
                raise ValueError("Spark snapshot readback failed")
            result.update(snapshot_id=str(pin), spark_snapshot_verified=True)
        topics = Counter(topic for row in rows for topic in row["topic_codes"])
        print(
            json.dumps(
                {
                    "mode": "WRITE" if args.execute_writes else "PLAN",
                    "target": TARGET,
                    "gold_build_id": build,
                    "build_inputs": inputs,
                    "row_count": count,
                    "source_video_count": len(videos),
                    "source_comment_count": len(comments),
                    "reconciled_group_term_count": len(old_rows),
                    "topic_row_counts": dict(topics),
                    "write_result": result,
                    "trino_verified": False,
                },
                ensure_ascii=True,
                indent=2,
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
