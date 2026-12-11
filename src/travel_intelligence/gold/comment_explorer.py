"""Pure, deterministic term/video projection over existing group memberships."""

import hashlib
import json
import unicodedata
from collections import defaultdict
from collections.abc import Callable


def digest(value: object) -> str:
    data = json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(",", ":"))
    return "sha256:" + hashlib.sha256(data.encode()).hexdigest()


def normalize(value: str) -> str:
    return " ".join(unicodedata.normalize("NFC", value).casefold().split())


def classify_term(term: str, rules: dict) -> list[str]:
    text = " " + normalize(term) + " "
    topics = [
        topic["code"]
        for topic in rules["topics"]
        if any(" " + normalize(cue) + " " in text for cue in topic["cues"])
    ]
    return topics or ["unclassified"]


def project_term_videos(
    videos: list[dict],
    comments: list[dict],
    grouped: dict,
    extract: Callable[[str], set[str]],
    rules: dict,
    negations: set[str],
) -> list[dict]:
    video_by_id = {v["video_sk"]: v for v in videos}
    comment_by_id = {c["comment_sk"]: c for c in comments}
    if len(comment_by_id) != len(comments) or len(video_by_id) != len(videos):
        raise ValueError("Duplicate source identities")
    terms = {
        key: extract(row["comment_text"] or "") for key, row in comment_by_id.items()
    }
    records = []
    topic_cache = {}
    for group, keys in sorted(
        grouped["group_comments"].items(), key=lambda x: str(x[0])
    ):
        province, keyword_id, keyword = group
        scope = "province" if keyword_id is None else "keyword"
        group_id = digest([scope, province, keyword_id, keyword])
        buckets = defaultdict(list)
        for key in sorted(keys):
            comment = comment_by_id[key]
            for term in sorted(terms[key]):
                buckets[(term, comment["video_sk"])].append(comment)
        for (term, video_id), matches in sorted(buckets.items()):
            if video_id not in video_by_id:
                raise ValueError("Comment video missing from pinned source")
            topic_cache.setdefault(term, classify_term(term, rules))
            url = video_by_id[video_id]["content_url"]
            records.append(
                {
                    "group_id": group_id,
                    "scope_type": scope,
                    "target_province_raw": province,
                    "keyword_id": keyword_id,
                    "keyword_raw": keyword,
                    "term_sk": digest([group_id, term]),
                    "term": term,
                    "video_sk": video_id,
                    "comment_count": len(matches),
                    "total_comment_count": len(keys),
                    "total_video_count": len(grouped["group_videos"][group]),
                    "topic_codes": topic_cache[term],
                    "cloud_eligible": term not in negations,
                    "content_url": url,
                    "evidence_sample": [
                        {
                            "comment_sk": row["comment_sk"],
                            "comment_text": row["comment_text"],
                            "content_url": url,
                        }
                        for row in matches[:2]
                    ],
                }
            )
    return records
