"""Preview TikTok comment terms from pinned Silver; no storage writes."""

import argparse
import hashlib
import json
import re
import unicodedata
from collections import Counter, defaultdict
from importlib.metadata import version
from pathlib import Path

from underthesea import word_tokenize

from scripts.smoke.spark_iceberg_smoke import build_spark


TABLE = "travel.silver_v2.tiktok_comment"

# Bộ lọc phục vụ xem thử; không phải phân loại cảm xúc.
STOPWORDS = {
    "và", "là", "thì", "mà", "của", "với", "nhưng",
    "cho", "để", "ở", "tại", "trong", "này", "đó",
    "mình", "tôi", "bạn", "em", "anh", "chị",
    "ơi", "ạ", "á", "nha", "nhé", "nè",
    "đi", "có", "quá", "xin", "nào", "vậy", "rồi", "luôn",
    "được", "đâu", "cũng", "đây", "về", "lên", "đã", "lắm",
    "vào", "mới", "còn", "đến", "gì",
}
NEGATIONS = {"không", "chưa", "chẳng", "chả", "đừng"}
# Chỉ chuẩn hóa alias đã thống nhất; tránh đoán các viết tắt mơ hồ.
NEGATION_ALIASES = {"ko": "không"}
WORD = re.compile(r"[^\W\d_]+(?:\s+[^\W\d_]+)*", re.UNICODE)
URL = re.compile(r"https?://\S+|www\.\S+", re.IGNORECASE)
MENTION = re.compile(r"(?<!\w)@[\w.]+", re.UNICODE)
# Cụm đã xuất hiện trong mẫu nguồn. Giữ nguyên cách viết sau chuẩn hóa
# chữ thường, không tự gộp các biến thể tôn giáo hoặc sửa nghĩa.
PROTECTED_PHRASES = {
    "nam mô a di đà phật",
    "nam mô a di đa phật",
    "nam mo a di đà phật",
    "nam mô a di đà phat",
    "nam mô a mi đà phật",
    "a di đà phật",
    "nam mô quan thế âm bồ tát",
    "nam mô quán thế âm bồ tát",
    "nam mô cao đài tiên ông đại bồ tát ma ha tát",
}
PHRASE_PATTERN = re.compile(
    r"(?<!\w)(" + "|".join(
        re.escape(phrase)
        for phrase in sorted(PROTECTED_PHRASES, key=lambda value: (-len(value), value))
    ) + r")(?!\w)",
)


def extract_terms(text: str) -> set[str]:
    text = unicodedata.normalize("NFC", text).lower()
    # Giữ ranh giới để không ghép phủ định qua URL hoặc mention đã bỏ.
    text = URL.sub(" . ", text)
    text = MENTION.sub(" . ", text)
    text = re.sub(r"\s+", " ", text).strip()

    tokens = []
    for part in PHRASE_PATTERN.split(text):
        if part in PROTECTED_PHRASES:
            tokens.append(part)
        elif part.strip():
            tokens.extend(token.strip() for token in word_tokenize(part) if token.strip())
    tokens = [NEGATION_ALIASES.get(token, token) for token in tokens]

    terms = set()
    index = 0
    while index < len(tokens):
        token = tokens[index]

        # Ghép phủ định với token ngay sau nếu là chữ.
        # Không vượt qua dấu câu.
        if token in NEGATIONS:
            if (
                index + 1 < len(tokens)
                and WORD.fullmatch(tokens[index + 1])
                and tokens[index + 1] not in STOPWORDS
                and tokens[index + 1] not in NEGATIONS
            ):
                terms.add(f"{token} {tokens[index + 1]}")
                index += 2
                continue

            terms.add(token)
        elif (
            WORD.fullmatch(token)
            and token not in STOPWORDS
            and len(token) >= 2
        ):
            terms.add(token)

        index += 1

    return terms


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-snapshot-id", required=True, type=int)
    parser.add_argument("--silver-build-id", required=True)
    parser.add_argument("--top", type=int, default=50)
    args = parser.parse_args()

    if args.silver_snapshot_id <= 0 or not 1 <= args.top <= 200:
        parser.error("Snapshot must be positive; --top must be 1–200")

    spark = build_spark()
    try:
        from pyspark.sql import functions as F

        rows = (
            spark.read
            .option("snapshot-id", str(args.silver_snapshot_id))
            .table(TABLE)
            .where(F.col("silver_build_id") == args.silver_build_id)
            .select("comment_sk", "video_sk", "comment_text")
            .collect()
        )

        if not rows:
            raise ValueError("No comments for the pinned Silver build")

        keys = [row["comment_sk"] for row in rows]
        if None in keys or len(keys) != len(set(keys)):
            raise ValueError("Missing or duplicate comment_sk")

        comment_counts = Counter()
        term_videos = defaultdict(set)
        empty_comments = 0
        comments_with_terms = 0

        for row in rows:
            text = row["comment_text"]
            if not text or not text.strip():
                empty_comments += 1
                continue
            if row["video_sk"] is None:
                raise ValueError("Comment has no video_sk")

            terms = extract_terms(text)
            if terms:
                comments_with_terms += 1

            # Một term chỉ được đếm một lần trong mỗi comment.
            comment_counts.update(terms)
            for term in terms:
                term_videos[term].add(row["video_sk"])

        ranked = sorted(
            comment_counts,
            key=lambda term: (-comment_counts[term], term),
        )
        cloud_ranked = [term for term in ranked if term not in NEGATIONS]

        def summarize(terms):
            return [
                {
                    "term": term,
                    "comment_count": comment_counts[term],
                    "video_count": len(term_videos[term]),
                }
                for term in terms[:args.top]
            ]

        report = {
            "mode": "PLAN",
            "writes_authorized": False,
            "silver_snapshot_id": str(args.silver_snapshot_id),
            "silver_build_id": args.silver_build_id,
            "comment_count": len(rows),
            "empty_comments": empty_comments,
            "comments_with_terms": comments_with_terms,
            "distinct_terms": len(comment_counts),
            "comments_without_terms": len(rows) - empty_comments - comments_with_terms,
            "counting_basis": "distinct_comment_sk_containing_term",
            "tokenizer": "underthesea",
            "tokenizer_version": version("underthesea"),
            "processor_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "stopwords": sorted(STOPWORDS),
            "negation_aliases": NEGATION_ALIASES,
            "protected_phrases": sorted(PROTECTED_PHRASES),
            "phrase_variant_policy": "preserve_source_spelling_no_variant_merging",
            "cloud_excluded_standalone_terms": sorted(NEGATIONS),
            "negation_rule": "immediate_next_token_only",
            "note": (
                "Exploratory term frequency, not sentiment. "
                "Different comment keys with identical text remain separate. "
                "Negation handling is heuristic."
            ),
            "top_terms": summarize(ranked),
            "cloud_terms": summarize(cloud_ranked),
        }
        print(json.dumps(report, ensure_ascii=True, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
