"""Read-only comparison of 30 pinned Silver predictions with local ViSoBERT."""

import json
from collections import Counter

import torch
import trino.dbapi
from transformers import AutoModelForSequenceClassification, AutoTokenizer


def main():
    connection = trino.dbapi.connect(host="trino", port=8080, user="sentiment_audit")
    cursor = connection.cursor()
    try:
        cursor.execute("""
            WITH samples AS (
              SELECT r.review_sk, r.review_text, s.sentiment_label, s.confidence,
                     s.model_fingerprint, s.processing_run_id,
                     row_number() OVER (
                       PARTITION BY s.sentiment_label ORDER BY r.review_sk
                     ) AS rn
              FROM travel.silver_v2.review
                FOR VERSION AS OF 8304672380610981183 r
              JOIN travel.silver_v2.review_sentiment
                FOR VERSION AS OF 4115992578405045808 s
                ON r.review_sk=s.review_sk
                AND r.enrichment_generation_id=s.enrichment_generation_id
                AND r.silver_build_id=s.silver_build_id
              WHERE length(r.review_text) BETWEEN 5 AND 180
            ) SELECT * FROM samples WHERE rn <= 10
            ORDER BY sentiment_label, review_sk
        """)
        names = [column[0] for column in cursor.description]
        rows = [dict(zip(names, row)) for row in cursor.fetchall()]
    finally:
        cursor.close()
        connection.close()
    torch.set_num_threads(2)
    path = "/workspace/models/visobert"
    tokenizer = AutoTokenizer.from_pretrained(path, local_files_only=True)
    model = AutoModelForSequenceClassification.from_pretrained(
        path, local_files_only=True
    ).eval()
    aliases = {"NEG": "negative", "POS": "positive", "NEU": "neutral"}
    matrix = Counter()
    for row in rows:
        encoded = tokenizer(row["review_text"], return_tensors="pt", truncation=False)
        if encoded["input_ids"].shape[1] > 256:
            raise RuntimeError("sample exceeds configured token budget")
        with torch.inference_mode():
            probs = torch.softmax(model(**encoded).logits, dim=-1)[0].tolist()
        index = max(range(3), key=probs.__getitem__)
        label = aliases[model.config.id2label[index]]
        matrix[(row["sentiment_label"], label)] += 1
        print(json.dumps({**row, "current_label": label,
                          "current_confidence": probs[index], "class_index": index},
                         ensure_ascii=False), flush=True)
    print(json.dumps({"samples": len(rows), "comparison": [
        {"saved": saved, "current": current, "count": count}
        for (saved, current), count in sorted(matrix.items())
    ], "writes": False}, sort_keys=True))


if __name__ == "__main__":
    main()
