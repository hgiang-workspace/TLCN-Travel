"""Pinned term exploration: complete comparison scope and exact video counts."""

import json
import logging
import re
from pathlib import Path

from fastapi import HTTPException

from travel_intelligence.api.database import GoldReadinessError, ReadOnlyDatabase
from travel_intelligence.gold.comment_explorer import digest, normalize

TABLE = "travel.gold_v2.tiktok_term_explorer"
GROUP_TABLE = "travel.gold_v2.fact_tiktok_group_comment_term"
TOPICS = [
    ("cost", "Giá cả"),
    ("transport", "Di chuyển"),
    ("food", "Ăn uống"),
    ("stay", "Lưu trú"),
    ("experience", "Trải nghiệm"),
    ("unclassified", "Chưa phân loại"),
]


def compare_terms(
    rows: list[dict],
    groups: list[dict],
    metric: str,
    topic: str,
    minimum: int,
    limit: int,
    q: str,
) -> dict:
    """Rank the full union, never interpret another group's top-N as absence."""
    by_group = {g["group_id"]: {} for g in groups}
    for row in rows:
        if row["term"] in by_group[row["group_id"]]:
            raise GoldReadinessError("Duplicate group term in explorer release")
        row = dict(row)
        denominator = next(
            g["total_comment_count"] for g in groups if g["group_id"] == row["group_id"]
        )
        if not 0 < row["video_count"] <= row["comment_count"] <= denominator:
            raise GoldReadinessError("Invalid explorer counts")
        row["comment_share"] = row["comment_count"] / denominator
        row["evidence_sample"] = json.loads(row.pop("evidence_json", "[]"))
        by_group[row["group_id"]][row["term"]] = row
    terms = set().union(*(set(items) for items in by_group.values()))
    output = []
    facets = {code: 0 for code, _ in TOPICS}
    for term in terms:
        found = [items.get(term) for items in by_group.values()]
        if max((item["comment_count"] if item else 0) for item in found) < minimum:
            continue
        if normalize(q) not in normalize(term):
            continue
        codes = next(item["topic_codes"] for item in found if item)
        for code in set(codes):
            if code in facets:
                facets[code] += 1
        sides = []
        for group, item in zip(groups, found):
            sides.append(
                item
                or {
                    "term_sk": digest([group["group_id"], term]),
                    "term": term,
                    "comment_count": 0,
                    "video_count": 0,
                    "comment_share": 0,
                    "evidence_sample": [],
                    "topic_codes": codes,
                }
            )
        key = {
            "comments": "comment_count",
            "videos": "video_count",
            "share": "comment_share",
        }[metric]
        values = [side[key] for side in sides]
        output.append(
            {
                "term": term,
                "topic_codes": codes,
                "sides": sides,
                "values": values,
                "rank_value": max(values),
                "delta_percentage_points": (
                    (sides[0]["comment_share"] - sides[1]["comment_share"]) * 100
                    if len(sides) == 2
                    else None
                ),
            }
        )
    total_before_topic = len(output)
    if topic != "all":
        output = [item for item in output if topic in item["topic_codes"]]
    output.sort(key=lambda item: (-item["rank_value"], item["term"]))
    return {
        "items": output[:limit],
        "matching_term_count": len(output),
        "scope_term_count": total_before_topic,
        "topics": [
            {"code": code, "label": label, "term_count": facets[code]}
            for code, label in TOPICS
        ],
        "scale_max": max((item["rank_value"] for item in output[:limit]), default=1),
    }


class CommentExplorer:
    def __init__(self, database: ReadOnlyDatabase, manifest: str | Path):
        self.database = database
        raw = json.loads(Path(manifest).read_text(encoding="utf-8"))
        if (
            raw.get("schema_version") != "comment-explorer-release-v1"
            or raw.get("table") != TABLE
            or raw.get("trino_verified") is not True
        ):
            raise ValueError("Unverified comment explorer release")
        for name in ("gold_build_id", "source_group_build_id"):
            if not re.fullmatch(r"sha256:[0-9a-f]{64}", raw.get(name, "")):
                raise ValueError("Invalid explorer build")
        for name in ("snapshot_id", "source_group_snapshot_id"):
            if (
                not isinstance(raw.get(name), str)
                or not raw[name].isdigit()
                or not 0 < int(raw[name]) < 2**63
            ):
                raise ValueError("Invalid explorer snapshot")
        self.release = raw

    def metadata(self) -> dict:
        return {
            key: self.release[key]
            for key in (
                "gold_build_id",
                "snapshot_id",
                "topic_version",
                "source_group_build_id",
            )
        } | {"topic_basis": "phrase_rule_suggestion_not_verified_intent_or_sentiment"}

    def base(self) -> tuple[str, list]:
        return (
            f" FROM {TABLE} FOR VERSION AS OF ? WHERE gold_build_id = ? ",
            [int(self.release["snapshot_id"]), self.release["gold_build_id"]],
        )

    def verify(self) -> None:
        from travel_intelligence.api.routes.social import (
            GROUP_TERMS_BUILD,
            GROUP_TERMS_SNAPSHOT,
        )

        if (
            self.release["source_group_build_id"] != GROUP_TERMS_BUILD
            or int(self.release["source_group_snapshot_id"]) != GROUP_TERMS_SNAPSHOT
        ):
            raise ValueError("Explorer and selector must use the same group release")
        base, params = self.base()
        rows = self.database.fetch_all("SELECT count(*) AS n" + base, params)
        if rows != [{"n": self.release["row_count"]}]:
            raise ValueError("Explorer snapshot count mismatch")

    def groups(self, ids: list[str]) -> list[dict]:
        rows = self.database.fetch_all(
            f"""
            SELECT group_id, scope_type, target_province_raw, keyword_id, keyword_raw,
                max(total_comment_count) AS total_comment_count,
                max(total_video_count) AS total_video_count,
                count_if(cloud_eligible) AS eligible_term_count
            FROM {GROUP_TABLE} FOR VERSION AS OF ? WHERE gold_build_id = ?
                AND group_id IN ({",".join("?" for _ in ids)})
            GROUP BY group_id, scope_type, target_province_raw, keyword_id, keyword_raw
        """,
            [
                int(self.release["source_group_snapshot_id"]),
                self.release["source_group_build_id"],
                *ids,
            ],
        )
        lookup = {row["group_id"]: row for row in rows}
        if set(lookup) != set(ids):
            raise HTTPException(
                404, "Nhóm thu thập không tồn tại trong bản dữ liệu này"
            )
        return [lookup[key] for key in ids]

    def explore(
        self, ids: list[str], metric: str, topic: str, minimum: int, limit: int, q: str
    ) -> dict:
        groups = self.groups(ids)
        base, params = self.base()
        rows = self.database.fetch_all(
            """
            SELECT group_id, term_sk, term, topic_codes,
                sum(comment_count) AS comment_count, count(*) AS video_count,
                json_format(CAST(transform(
                    slice(flatten(array_agg(evidence_sample ORDER BY video_sk)),1,2),
                    e -> map(ARRAY['comment_sk','comment_text','content_url'],
                        ARRAY[e.comment_sk,e.comment_text,e.content_url])
                ) AS JSON)) AS evidence_json
        """
            + base
            + f"""
            AND cloud_eligible=true AND group_id IN ({",".join("?" for _ in ids)})
            GROUP BY group_id, term_sk, term, topic_codes
        """,
            [*params, *ids],
        )
        return {
            **compare_terms(rows, groups, metric, topic, minimum, limit, q),
            "groups": groups,
            "metric": metric,
            "topic": topic,
            "limit": limit,
            "min_comments": minimum,
            **self.metadata(),
        }

    def videos(self, group_id: str, term_sk: str, limit: int) -> dict:
        self.groups([group_id])
        base, params = self.base()
        rows = self.database.fetch_all(
            "SELECT video_sk, content_url, comment_count, term "
            + base
            + " AND group_id=? AND term_sk=? AND cloud_eligible=true "
            " ORDER BY comment_count DESC, video_sk",
            [*params, group_id, term_sk],
        )
        if not rows:
            raise HTTPException(404, "Từ chưa có bình luận trong nhóm này")
        total = sum(row["comment_count"] for row in rows)
        return {
            "items": [
                dict(row, comment_share=row["comment_count"] / total)
                for row in rows[:limit]
            ],
            "term": rows[0]["term"],
            "group_id": group_id,
            "total_comment_count": total,
            "total_video_count": len(rows),
            "top_video_share": rows[0]["comment_count"] / total,
            "top_five_share": sum(r["comment_count"] for r in rows[:5]) / total,
            "remaining_comment_count": sum(r["comment_count"] for r in rows[limit:]),
            "remaining_video_count": max(0, len(rows) - limit),
            **self.metadata(),
        }


def initialize_comment_explorer(app) -> None:
    app.state.comment_explorer = None
    path = app.state.settings.comment_explorer_manifest
    if not Path(path).is_file():
        return
    try:
        service = CommentExplorer(app.state.database, path)
        service.verify()
    except (OSError, ValueError, KeyError, GoldReadinessError):
        logging.getLogger(__name__).exception("Comment explorer release unavailable")
        return
    app.state.comment_explorer = service
