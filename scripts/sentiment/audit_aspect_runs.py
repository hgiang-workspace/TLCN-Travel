"""Read-only stratified legacy aspect/run audit using pinned source segments."""

import json
from collections import Counter

import torch
import trino.dbapi
from transformers import AutoModelForSequenceClassification, AutoTokenizer


def main():
    conn = trino.dbapi.connect(host="trino", port=8080, user="aspect_audit")
    cursor = conn.cursor()
    try:
        cursor.execute("""
            WITH samples AS (
              SELECT aspect_sentiment_id, segment_text, sentiment_label,
                confidence, processing_run_id,
                row_number() OVER (
                  PARTITION BY processing_run_id, sentiment_label
                  ORDER BY aspect_sentiment_id
                ) rn
              FROM travel.silver.review_aspect_sentiment
                FOR VERSION AS OF 8369265112345717284
              WHERE source_id='tripadvisor' AND length(segment_text) BETWEEN 5 AND 180
            ) SELECT * FROM samples WHERE rn=1
            ORDER BY processing_run_id, sentiment_label
        """)
        names = [col[0] for col in cursor.description]
        rows = [dict(zip(names, row)) for row in cursor.fetchall()]
    finally:
        cursor.close()
        conn.close()
    torch.set_num_threads(2)
    path = "/workspace/models/visobert"
    tokenizer = AutoTokenizer.from_pretrained(path, local_files_only=True)
    model = AutoModelForSequenceClassification.from_pretrained(
        path, local_files_only=True
    ).eval()
    aliases = {"NEG": "negative", "POS": "positive", "NEU": "neutral"}
    matrix = Counter()
    runs = set()
    for row in rows:
        encoded = tokenizer(row["segment_text"], return_tensors="pt", truncation=False)
        if encoded["input_ids"].shape[1] > 256:
            raise RuntimeError("sample exceeds configured token budget")
        with torch.inference_mode():
            probs = torch.softmax(model(**encoded).logits, dim=-1)[0].tolist()
        index = max(range(3), key=probs.__getitem__)
        current = aliases[model.config.id2label[index]]
        matrix[(row["sentiment_label"], current)] += 1
        runs.add(row["processing_run_id"])
        print(json.dumps({
            "aspect_sentiment_id": row["aspect_sentiment_id"],
            "processing_run_id": row["processing_run_id"],
            "saved": row["sentiment_label"], "current": current,
            "saved_confidence": row["confidence"], "current_confidence": probs[index],
        }), flush=True)
    print(json.dumps({"samples": len(rows), "runs": len(runs), "writes": False,
                      "comparison": [
                          {"saved": a, "current": b, "count": count}
                          for (a, b), count in sorted(matrix.items())
                      ]}), flush=True)


if __name__ == "__main__":
    main()
