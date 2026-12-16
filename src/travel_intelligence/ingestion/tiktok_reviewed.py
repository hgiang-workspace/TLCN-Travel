"""Bronze adapters for TikTok text reviews and their source evidence."""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .tiktok_geography import FIELDS, bronze_geography, load_geography
from .tripadvisor import BronzeRow, batch_id_for, canonical_json, payload_hash

ADAPTER_VERSION = "tiktok-reviewed-adapter-v1"
RECORD_TYPE = "reviewed_video_v1"
SNAPSHOT_ADAPTER_VERSION = "tiktok-reviewed-snapshot-adapter-v1"
SNAPSHOT_RECORD_TYPE = "reviewed_video_snapshot"
REVIEW_FIELDS = {
    "relevance_status",
    "review_basis",
    "review_note",
    "source_video_verified",
}


@dataclass(frozen=True)
class ReviewedTikTokBatch:
    batch_id: str
    input_sha256: str
    raw_sha256: str | None
    rows: tuple[BronzeRow, ...]
    association_count: int
    raw_observation_count: int | None
    label_counts: dict[str, int]
    nested_review_count: int
    source_id: str = "tiktok"
    record_type: str = RECORD_TYPE
    nested_field: str = "comments"
    rejected_records: int = 0
    cleaned_sha256: str | None = None

    @property
    def accepted_records(self) -> int:
        return len(self.rows)


def _timestamp(value: Any) -> datetime:
    if not isinstance(value, str):
        raise ValueError("Missing observation timestamp")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise ValueError("Observation timestamp needs an explicit timezone")
    return parsed


def _identity(row: dict[str, Any]) -> tuple[str, str]:
    if row.get("platform") != "tiktok" or not isinstance(row.get("video_id"), str):
        raise ValueError("Expected TikTok platform and string video ID")
    if not row["video_id"].isdigit():
        raise ValueError("Invalid TikTok video ID")
    return row["platform"], row["video_id"]


def _review_label(video: dict[str, Any]) -> str:
    label = video.get("relevance_status")
    if label not in {"relevant", "irrelevant", "uncertain", "unreviewed"}:
        raise ValueError("Unsupported relevance label")
    if video.get("source_video_verified") is not False or video.get(
        "review_basis"
    ) not in {"automated_description_screen", "preliminary_description_review"}:
        raise ValueError("Review must retain its preliminary text-only provenance")
    for field in ("like_count", "comment_count", "share_count", "view_count"):
        value = video.get(field)
        if value is not None and (type(value) is not int or value < 0):
            raise ValueError("Counters must be nonnegative integers or null")
    parts = [video.get(k) for k in ("like_count", "comment_count", "share_count")]
    expected_total = sum(parts) if all(v is not None for v in parts) else None
    if video.get("total_engagement") != expected_total:
        raise ValueError("Engagement total incorrectly handles missing components")
    return label


def adapt_reviewed_tiktok(
    reviewed_path: str | Path,
    raw_path: str | Path,
    *,
    ingested_at: datetime | None = None,
) -> ReviewedTikTokBatch:
    """Validate completely before returning any publishable rows; no writes/network."""
    reviewed_path, raw_path = Path(reviewed_path), Path(raw_path)
    reviewed_bytes, raw_bytes = reviewed_path.read_bytes(), raw_path.read_bytes()
    reviewed = json.loads(reviewed_bytes.decode("utf-8-sig"))
    raw = json.loads(raw_bytes.decode("utf-8-sig"))
    raw_hash = hashlib.sha256(raw_bytes).hexdigest()
    reviewed_hash = hashlib.sha256(reviewed_bytes).hexdigest()
    metadata = reviewed["metadata"]
    geography = load_geography() if metadata.get("geography_mapping") else None
    if (
        metadata.get("format_version") != "tiktok-cleaned-v1"
        or metadata.get("source_sha256") != raw_hash
        or metadata.get("review_scope") != "description_only_not_video_verified"
        or metadata.get("ready_for_publication") is not False
    ):
        raise ValueError("Reviewed metadata/hash/scope does not match raw evidence")
    if raw["run"].get("raw_format_version") != "tiktok-observations-v1":
        raise ValueError("Unsupported raw TikTok format")

    observations: dict[str, dict[str, Any]] = {}
    histories: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    comment_evidence: dict[str, set[tuple[Any, Any, Any]]] = {}
    for item in raw["observations"]:
        key = _identity(item)
        oid = item.get("observation_id")
        if not isinstance(oid, str) or not oid or oid in observations:
            raise ValueError("Missing/duplicate raw observation ID")
        _timestamp(item.get("observed_at"))
        observations[oid] = item
        histories[key].append(item)
        comment_evidence[oid] = {
            (c.get("source_comment_id"), c.get("author"), c.get("text"))
            for c in item.get("comments", [])
        }
    if not observations:
        raise ValueError("Empty raw observations")

    expected_links: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    raw_links_by_video: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    mappings: dict[str, tuple[str, str]] = {}
    raw_geography = {}
    for link in raw["associations"]:
        oid = link["observation_id"]
        item = observations.get(oid)
        if item is None or item["video_id"] != link["video_id"]:
            raise ValueError("Broken raw association")
        kid = link["keyword_id"]
        mapping = link["keyword"], link["province"]
        if not all(isinstance(v, str) and v.strip() for v in (kid, *mapping)):
            raise ValueError("Missing keyword/province mapping")
        if kid in mappings and mappings[kid] != mapping:
            raise ValueError("Conflicting keyword/province mapping")
        mappings[kid] = mapping
        if any(name in link for name in FIELDS):
            if geography is None:
                raise ValueError("Reviewed TikTok lost the raw geography metadata")
            ids = geography.validate(link)
            if kid in raw_geography and raw_geography[kid] != ids:
                raise ValueError("Conflicting raw TikTok geography IDs")
            raw_geography[kid] = ids
        expected_links[(*_identity(item), kid)].add(oid)
        raw_links_by_video[_identity(item)].append(link)

    links_by_video: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    seen_links = set()
    for link in reviewed["associations"]:
        key = _identity(link)
        identity = (*key, link["keyword_id"])
        if identity in seen_links or identity not in expected_links:
            raise ValueError("Duplicate or unknown reviewed association")
        if (
            set(link["observation_ids"]) != expected_links[identity]
            or (link["keyword"], link["province"]) != mappings[link["keyword_id"]]
            or link.get("province_role") != "search_target_not_verified_video_location"
        ):
            raise ValueError("Reviewed association lost or changed raw evidence")
        if link["keyword_id"] in raw_geography and any(
            link.get(name) != value
            for name, value in raw_geography[link["keyword_id"]].items()
        ):
            raise ValueError("Reviewed association lost or changed raw geography IDs")
        seen_links.add(identity)
        links_by_video[key].append(link)
    if seen_links != set(expected_links):
        raise ValueError("Reviewed associations are incomplete")

    comments_by_video: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    seen_comments = set()
    covered_comments: dict[str, set[tuple[Any, Any, Any]]] = defaultdict(set)
    for comment in reviewed["comments"]:
        key = _identity(comment)
        identity = (*key, comment["comment_key"])
        if identity in seen_comments or not comment.get("observation_ids"):
            raise ValueError("Duplicate comment or missing comment lineage")
        evidence = (
            comment.get("source_comment_id"),
            comment.get("author"),
            comment.get("text"),
        )
        for oid in comment["observation_ids"]:
            if (
                oid not in observations
                or _identity(observations[oid]) != key
                or evidence not in comment_evidence[oid]
            ):
                raise ValueError("Comment text/author/lineage differs from raw")
            covered_comments[oid].add(evidence)
        seen_comments.add(identity)
        comments_by_video[key].append(comment)
    if any(
        covered_comments[oid] != evidence for oid, evidence in comment_evidence.items()
    ):
        raise ValueError("Reviewed comments lost raw comment evidence")

    batch_id = batch_id_for(
        reviewed_bytes + b"\n" + raw_bytes, "tiktok", ADAPTER_VERSION
    )
    now = ingested_at or datetime.now(timezone.utc)
    if now.utcoffset() is None:
        raise ValueError("ingested_at must have a timezone")
    ingested = now.astimezone(timezone.utc).isoformat()
    rows = []
    seen_videos = set()
    labels: Counter[str] = Counter()
    for position, video in enumerate(reviewed["videos"]):
        key = _identity(video)
        if key in seen_videos or key not in histories or not links_by_video[key]:
            raise ValueError("Duplicate video or missing raw video/keyword linkage")
        seen_videos.add(key)
        latest = max(
            histories[key],
            key=lambda r: (_timestamp(r["observed_at"]), r["observation_id"]),
        )
        # Every original field except nested comments must survive cleanup exactly.
        if any(video.get(k) != v for k, v in latest.items() if k != "comments"):
            raise ValueError("Reviewed video does not match the latest raw measurement")
        labels[_review_label(video)] += 1
        payload = {
            "adapter_version": ADAPTER_VERSION,
            "source_metadata": metadata,
            "reviewed_input_sha256": reviewed_hash,
            "raw_input_sha256": raw_hash,
            # Keep the merged run header/error ledger once, not once per video.
            "raw_batch_header": (
                {
                    k: v
                    for k, v in raw.items()
                    if k not in {"observations", "associations"}
                }
                if position == 0
                else None
            ),
            "video": video,
            "observations": histories[key],
            "raw_associations": raw_links_by_video[key],
            "associations": links_by_video[key],
            "comments": comments_by_video[key],
            **bronze_geography(links_by_video[key], metadata, geography),
        }
        rows.append(
            BronzeRow(
                source_row_index=position,
                source_id="tiktok",
                record_type=RECORD_TYPE,
                source_record_id=f"tiktok:video:{key[1]}",
                source_uri=video["video_url"],
                batch_id=batch_id,
                ingested_at=ingested,
                source_collected_at_raw=video["observed_at"],
                source_file=str(reviewed_path),
                payload_hash=payload_hash(payload),
                payload_json=canonical_json(payload),
            )
        )
    if seen_videos != set(histories):
        raise ValueError("Reviewed file is missing raw videos")
    return ReviewedTikTokBatch(
        batch_id=batch_id,
        input_sha256=reviewed_hash,
        raw_sha256=raw_hash,
        rows=tuple(rows),
        association_count=len(seen_links),
        raw_observation_count=len(observations),
        label_counts=dict(labels),
        nested_review_count=len(seen_comments),
    )


def adapt_reviewed_tiktok_snapshot(
    reviewed_path: str | Path, cleaned_path: str | Path
) -> ReviewedTikTokBatch:
    """Validate a text review against its cleaned snapshot and keep both SHA-256s."""
    reviewed_path, cleaned_path = Path(reviewed_path), Path(cleaned_path)
    reviewed_bytes, cleaned_bytes = (
        reviewed_path.read_bytes(),
        cleaned_path.read_bytes(),
    )
    reviewed = json.loads(reviewed_bytes.decode("utf-8-sig"))
    cleaned = json.loads(cleaned_bytes.decode("utf-8-sig"))
    reviewed_hash = hashlib.sha256(reviewed_bytes).hexdigest()
    cleaned_hash = hashlib.sha256(cleaned_bytes).hexdigest()
    metadata = reviewed["metadata"]
    geography = load_geography() if metadata.get("geography_mapping") else None
    cleaned_metadata = cleaned["metadata"]
    if (
        cleaned_metadata.get("format_version") != "tiktok-cleaned-v1"
        or not cleaned_metadata.get("source_sha256")
        or cleaned_metadata.get("ready_for_publication") is not False
        or metadata.get("review_scope") != "description_only_not_video_verified"
        or {k: v for k, v in metadata.items() if k != "review_scope"}
        != cleaned_metadata
    ):
        raise ValueError("Reviewed metadata/scope does not match the cleaned snapshot")

    cleaned_videos = {_identity(video): video for video in cleaned["videos"]}
    if not cleaned_videos or len(cleaned_videos) != len(cleaned["videos"]):
        raise ValueError("Empty cleaned snapshot or duplicate cleaned videos")
    if len(reviewed["videos"]) != len(cleaned_videos):
        raise ValueError("Reviewed video count differs from the cleaned snapshot")

    related = {}
    for field, id_field in (
        ("associations", "keyword_id"),
        ("comments", "comment_key"),
    ):
        if not isinstance(cleaned[field], list) or reviewed[field] != cleaned[field]:
            raise ValueError(f"Reviewed {field} differ from the cleaned snapshot")
        by_video = defaultdict(list)
        seen = set()
        for item in cleaned[field]:
            key = _identity(item)
            item_id = item.get(id_field)
            if not isinstance(item_id, str) or not item_id.strip():
                raise ValueError(f"Invalid TikTok {id_field} in cleaned snapshot")
            identity = (*key, item_id)
            if key not in cleaned_videos or identity in seen:
                raise ValueError(f"Unknown video or duplicate entry in {field}")
            seen.add(identity)
            by_video[key].append(item)
        related[field] = by_video

    batch_id = batch_id_for(
        reviewed_bytes + b"\n" + cleaned_bytes, "tiktok", SNAPSHOT_ADAPTER_VERSION
    )
    ingested = datetime.now(timezone.utc).isoformat()
    rows = []
    labels: Counter[str] = Counter()
    for position, video in enumerate(reviewed["videos"]):
        key = _identity(video)
        original = cleaned_videos.pop(key, None)
        if original is None or (
            {k: v for k, v in video.items() if k not in REVIEW_FIELDS}
            != {k: v for k, v in original.items() if k not in REVIEW_FIELDS}
        ):
            raise ValueError(
                "Reviewed video differs from the cleaned snapshot or is duplicated"
            )
        labels[_review_label(video)] += 1
        _timestamp(video.get("observed_at"))
        payload = {
            "adapter_version": SNAPSHOT_ADAPTER_VERSION,
            "source_metadata": metadata,
            "reviewed_input_sha256": reviewed_hash,
            "cleaned_input_sha256": cleaned_hash,
            "video": video,
            "associations": related["associations"][key],
            "comments": related["comments"][key],
            **bronze_geography(related["associations"][key], metadata, geography),
        }
        rows.append(
            BronzeRow(
                source_row_index=position,
                source_id="tiktok",
                record_type=SNAPSHOT_RECORD_TYPE,
                source_record_id=f"tiktok:video:{key[1]}",
                source_uri=video["video_url"],
                batch_id=batch_id,
                ingested_at=ingested,
                source_collected_at_raw=video["observed_at"],
                source_file=str(reviewed_path),
                payload_hash=payload_hash(payload),
                payload_json=canonical_json(payload),
            )
        )
    return ReviewedTikTokBatch(
        batch_id=batch_id,
        input_sha256=reviewed_hash,
        raw_sha256=None,
        rows=tuple(rows),
        association_count=len(cleaned["associations"]),
        raw_observation_count=None,
        label_counts=dict(labels),
        nested_review_count=len(cleaned["comments"]),
        record_type=SNAPSHOT_RECORD_TYPE,
        cleaned_sha256=cleaned_hash,
    )
