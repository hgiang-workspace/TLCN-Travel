"""Read-only preview of comment terms by source target province and keyword."""

import argparse
import hashlib
import json
from collections import Counter, defaultdict
from importlib.metadata import version
from pathlib import Path

from pyspark.sql import functions as F

from scripts.gold.plan_tiktok_comment_terms import NEGATIONS, TABLE, extract_terms
from scripts.smoke.spark_iceberg_smoke import build_spark

VIDEOS = "travel.silver_v2.tiktok_video"


def label(value):
    return value.strip() if isinstance(value, str) else ""


def aggregate_groups(video_rows, comments, *, include_province=False):
    """Shared deterministic counts/evidence; province scopes use distinct memberships."""
    if not video_rows or not comments:
        raise ValueError("Requested paired Silver build is empty")
    for rows, key in ((video_rows, "video_sk"), (comments, "comment_sk")):
        keys = [row[key] for row in rows]
        if any(not value for value in keys) or len(keys) != len(set(keys)):
            raise ValueError(f"Missing or duplicate {key}")
    videos = {row["video_sk"]: row for row in video_rows}
    groups_for_video = {}
    missing_mapping_links = 0
    duplicate_links_removed = 0
    labels_for_id = defaultdict(set)
    for video in video_rows:
        groups = set()
        for mapping in video["keyword_mappings"] or []:
            province = label(mapping["target_province_raw"])
            keyword_id = label(mapping["keyword_id"])
            keyword = label(mapping["keyword_raw"])
            if not province or not keyword_id or not keyword:
                missing_mapping_links += 1
                continue
            group = (province, keyword_id, keyword)
            if group in groups:
                duplicate_links_removed += 1
            groups.add(group)
            labels_for_id[keyword_id].add((province, keyword))
        if include_province:
            groups.update((province, None, None) for province in {group[0] for group in groups})
        groups_for_video[video["video_sk"]] = groups
    if any(len(values) > 1 for values in labels_for_id.values()):
        raise ValueError("Keyword ID has conflicting source labels; review mapping first")

    group_comments = defaultdict(set)
    group_videos = defaultdict(set)
    group_relevance = defaultdict(Counter)
    counts = defaultdict(Counter)
    term_videos = defaultdict(set)
    term_examples = defaultdict(list)
    province_comments = defaultdict(set)
    ungrouped_comments = 0
    empty_comments = 0
    for row in sorted(comments, key=lambda item: item["comment_sk"]):
        video = videos.get(row["video_sk"])
        if video is None:
            raise ValueError("Comment does not join to pinned video snapshot")
        groups = groups_for_video[row["video_sk"]]
        if not groups:
            ungrouped_comments += 1
        text = row["comment_text"]
        if text is None or not text.strip():
            empty_comments += 1
            terms = set()
        else:
            terms = extract_terms(text)
        for group in groups:
            group_comments[group].add(row["comment_sk"])
            group_videos[group].add(row["video_sk"])
            province_comments[group[0]].add(row["comment_sk"])
            group_relevance[group][video["relevance_status"] or "unreviewed"] += 1
            counts[group].update(terms)
            for term in terms:
                term_videos[(group, term)].add(row["video_sk"])
                if len(term_examples[(group, term)]) < 2:
                    term_examples[(group, term)].append({
                        "comment_sk": row["comment_sk"],
                        "comment_text": text,
                        "video_sk": row["video_sk"],
                        "content_url": video["content_url"],
                    })

    return {
        "group_comments": group_comments,
        "group_videos": group_videos,
        "group_relevance": group_relevance,
        "counts": counts,
        "term_videos": term_videos,
        "term_examples": term_examples,
        "province_comments": province_comments,
        "ungrouped_comments": ungrouped_comments,
        "empty_comments": empty_comments,
        "missing_mapping_links": missing_mapping_links,
        "duplicate_links_removed": duplicate_links_removed,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--video-snapshot-id", type=int, required=True)
    parser.add_argument("--comment-snapshot-id", type=int, required=True)
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument("--province")
    parser.add_argument("--keyword-id")
    parser.add_argument("--top", type=int, default=15)
    args = parser.parse_args()
    if (not 0 < args.video_snapshot_id <= 9223372036854775807
            or not 0 < args.comment_snapshot_id <= 9223372036854775807
            or not 1 <= args.top <= 100):
        parser.error("Positive BIGINT snapshots and --top 1..100 required")

    spark = build_spark()
    try:
        video_rows = (
            spark.read.option("snapshot-id", str(args.video_snapshot_id)).table(VIDEOS)
            .where(F.col("silver_build_id") == args.silver_build_id)
            .select("video_sk", "keyword_mappings", "relevance_status", "content_url")
            .collect()
        )
        comments = (
            spark.read.option("snapshot-id", str(args.comment_snapshot_id)).table(TABLE)
            .where(F.col("silver_build_id") == args.silver_build_id)
            .select("comment_sk", "video_sk", "comment_text").collect()
        )
        aggregated = aggregate_groups(video_rows, comments)
        group_comments = aggregated["group_comments"]
        group_videos = aggregated["group_videos"]
        group_relevance = aggregated["group_relevance"]
        counts = aggregated["counts"]
        term_videos = aggregated["term_videos"]
        term_examples = aggregated["term_examples"]
        province_comments = aggregated["province_comments"]
        ungrouped_comments = aggregated["ungrouped_comments"]
        empty_comments = aggregated["empty_comments"]
        missing_mapping_links = aggregated["missing_mapping_links"]
        duplicate_links_removed = aggregated["duplicate_links_removed"]

        summaries = []
        previews = []
        for group in sorted(group_comments):
            province, keyword_id, keyword = group
            summary = {
                "target_province_raw": province,
                "keyword_id": keyword_id,
                "keyword_raw": keyword,
                "comment_count": len(group_comments[group]),
                "video_count": len(group_videos[group]),
                "distinct_terms": len(counts[group]),
                "comment_counts_by_video_relevance": dict(sorted(group_relevance[group].items())),
            }
            summaries.append(summary)
            if ((args.province and province != args.province)
                    or (args.keyword_id and keyword_id != args.keyword_id)):
                continue
            ranked = sorted(
                (term for term in counts[group] if term not in NEGATIONS),
                key=lambda term: (-counts[group][term], term),
            )
            previews.append({
                **summary,
                "top_terms": [{
                    "term": term,
                    "comment_count": counts[group][term],
                    "video_count": len(term_videos[(group, term)]),
                    "examples": term_examples[(group, term)],
                } for term in ranked[:args.top]],
            })

        processor = Path(__file__).with_name("plan_tiktok_comment_terms.py")
        print(json.dumps({
            "mode": "PLAN", "writes_authorized": False,
            "video_snapshot_id": str(args.video_snapshot_id),
            "comment_snapshot_id": str(args.comment_snapshot_id),
            "silver_build_id": args.silver_build_id,
            "processor_sha256": hashlib.sha256(processor.read_bytes()).hexdigest(),
            "tokenizer_version": version("underthesea"),
            "source_video_count": len(video_rows),
            "source_comment_count": len(comments),
            "empty_comments": empty_comments,
            "comments_without_usable_mapping": ungrouped_comments,
            "incomplete_mapping_links": missing_mapping_links,
            "duplicate_mapping_links_removed": duplicate_links_removed,
            "group_count": len(summaries),
            "province_count": len(province_comments),
            "matched_preview_groups": len(previews),
            "groups": summaries,
            "province_summary": [
                {"target_province_raw": province, "distinct_comment_count": len(keys)}
                for province, keys in sorted(province_comments.items())
            ],
            "previews": previews,
            "scope": "all_video_relevance_labels_preserved; source_search_target_not_verified_location",
            "note": "Each comment key contributes once per term per group. Groups overlap; never sum keyword counts for province totals. No sentiment or verified place attribution. Identical text under different comment keys remains separate.",
        }, ensure_ascii=True, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
