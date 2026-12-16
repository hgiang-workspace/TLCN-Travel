"""Verify committed Spark output via Trino; emit a serving manifest, no writes."""

import argparse
import json
from dataclasses import replace
from pathlib import Path

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.gold.comment_explorer import digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", required=True)
    parser.add_argument("--trino-host", default="trino")
    args = parser.parse_args()
    report = json.loads(Path(args.report).read_text(encoding="utf-8-sig"))
    inputs = report["build_inputs"]
    result = report["write_result"]
    if (
        report["mode"] != "WRITE"
        or not result["spark_snapshot_verified"]
        or report["target"] != "travel.gold_v2.tiktok_term_explorer"
        or digest(inputs) != report["gold_build_id"]
    ):
        raise ValueError("Expected verified, content-addressed Spark WRITE")
    database = TrinoDatabase(
        replace(ApiSettings.from_env(), trino_host=args.trino_host)
    )
    parameters = [int(result["snapshot_id"]), report["gold_build_id"]]
    base = """ FROM travel.gold_v2.tiktok_term_explorer
        FOR VERSION AS OF ? WHERE gold_build_id=? """
    check = database.fetch_all(
        """
        SELECT count(*) AS rows,
            count(DISTINCT ROW(group_id,term_sk,video_sk)) AS keys,
            count_if(comment_count<=0 OR comment_count>total_comment_count OR
                total_video_count<=0 OR cardinality(topic_codes)=0) AS invalid
    """
        + base,
        parameters,
    )[0]
    if check != {
        "rows": report["row_count"],
        "keys": report["row_count"],
        "invalid": 0,
    }:
        raise ValueError("Trino row/key/count checks failed")
    reconciliation = database.fetch_all(
        """
        WITH new_terms AS (
            SELECT group_id, term_sk, sum(comment_count) AS comments,
                count(*) AS videos, max(total_comment_count) AS total_comments,
                max(total_video_count) AS total_videos
    """
        + base
        + """ GROUP BY group_id, term_sk
        ), old_terms AS (
            SELECT * FROM travel.gold_v2.fact_tiktok_group_comment_term
            FOR VERSION AS OF ? WHERE gold_build_id=?
        )
        SELECT count(*) AS terms,
            count_if(n.term_sk IS NULL OR o.term_sk IS NULL OR
                n.comments IS DISTINCT FROM o.comment_count OR
                n.videos IS DISTINCT FROM o.video_count OR
                n.total_comments IS DISTINCT FROM o.total_comment_count OR
                n.total_videos IS DISTINCT FROM o.total_video_count) AS differences
        FROM new_terms n FULL JOIN old_terms o
          ON n.group_id=o.group_id AND n.term_sk=o.term_sk
    """,
        [
            *parameters,
            int(inputs["source_group_snapshot_id"]),
            inputs["source_group_build_id"],
        ],
    )[0]
    if reconciliation != {
        "terms": report["reconciled_group_term_count"],
        "differences": 0,
    }:
        raise ValueError("Trino source reconciliation failed")
    print(
        json.dumps(
            {
                "schema_version": "comment-explorer-release-v1",
                "table": report["target"],
                "gold_build_id": report["gold_build_id"],
                "snapshot_id": result["snapshot_id"],
                "row_count": report["row_count"],
                "topic_version": inputs["topic_version"],
                "source_group_build_id": inputs["source_group_build_id"],
                "source_group_snapshot_id": inputs["source_group_snapshot_id"],
                "trino_verified": True,
                "source_terms_verified": reconciliation["terms"],
                "source_silver_build_id": inputs["silver_build_id"],
                "rules_sha256": inputs["rules_sha256"],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
