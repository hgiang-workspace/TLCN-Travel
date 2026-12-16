import argparse
import hashlib
import json
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from travel_intelligence.ingestion.tiktok_geography import FIELDS, load_geography


def parse_time(value):
    if not isinstance(value, str):
        raise ValueError("Thieu observed_at")

    result = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if result.utcoffset() is None:
        raise ValueError(f"Thoi gian chua co mui gio: {value}")

    return result


def validate_counter(value, field, video_id):
    if value is None:
        return None

    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"Counter khong hop le: {video_id}, {field}")

    return value


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    if args.input.resolve() == args.output.resolve():
        raise ValueError("Khong duoc ghi de raw")

    if args.output.exists():
        raise FileExistsError("File output da ton tai; hay chon ten moi")

    source_bytes = args.input.read_bytes()
    batch = json.loads(source_bytes.decode("utf-8-sig"))

    observations = batch["observations"]
    associations = batch["associations"]
    annotated = any(name in row for row in associations for name in FIELDS)
    geography = load_geography() if annotated else None
    if (
        geography is not None
        and batch["run"].get("geography_mapping") != geography.metadata
    ):
        raise ValueError("Raw TikTok geography metadata differs from the catalogs")
    if geography is None and batch["run"].get("geography_mapping"):
        raise ValueError("Raw TikTok geography IDs are missing")

    latest = {}
    observation_index = {}
    comments = {}
    links = {}
    comment_occurrences = 0

    # Chọn toàn bộ bản đo mới nhất, không trộn các counter giữa các đợt.
    for row in observations:
        platform = row.get("platform")
        video_id = row.get("video_id")
        observation_id = row.get("observation_id")

        if platform != "tiktok" or not video_id or not observation_id:
            raise ValueError("Observation thieu platform/video_id/observation_id")

        if observation_id in observation_index:
            raise ValueError(f"Trung observation_id: {observation_id}")

        observation_index[observation_id] = row
        key = (platform, video_id)
        timestamp = parse_time(row.get("observed_at"))
        ordering = (timestamp, observation_id)

        previous = latest.get(key)
        if previous is None or ordering > previous[0]:
            latest[key] = (ordering, row)

        # Gom mẫu bình luận từ mọi lần quan sát.
        for comment in row.get("comments", []):
            comment_occurrences += 1
            text = comment.get("text")

            if not isinstance(text, str) or not text.strip():
                raise ValueError(f"Binh luan rong: {video_id}")

            author = comment.get("author")
            source_comment_id = comment.get("source_comment_id")

            if source_comment_id:
                comment_key = "source:" + str(source_comment_id)
                basis = "source_comment_id"
            else:
                payload = json.dumps(
                    [author, text],
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
                comment_key = (
                    "local:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()
                )
                basis = "exact_author_text_within_video"

            identity = (platform, video_id, comment_key)

            if identity not in comments:
                comments[identity] = {
                    "platform": platform,
                    "video_id": video_id,
                    "comment_key": comment_key,
                    "source_comment_id": source_comment_id,
                    "author": author,
                    "text": text,
                    "dedup_basis": basis,
                    "observation_ids": [],
                }

            evidence = comments[identity]["observation_ids"]
            if observation_id not in evidence:
                evidence.append(observation_id)

    # Giữ toàn bộ liên kết, kể cả keyword không thuộc lần quan sát mới nhất.
    for association in associations:
        observation_id = association.get("observation_id")
        observed = observation_index.get(observation_id)

        if observed is None:
            raise ValueError(f"Lien ket khong co observation: {observation_id}")

        video_id = association.get("video_id")
        keyword_id = association.get("keyword_id")
        keyword = association.get("keyword")
        province = association.get("province")

        if observed["video_id"] != video_id:
            raise ValueError("Video trong association khong khop observation")

        if not all(
            isinstance(value, str) and value.strip()
            for value in (keyword_id, keyword, province)
        ):
            raise ValueError(f"Thieu keyword/tinh: {video_id}")

        key = (observed["platform"], video_id, keyword_id)
        mapping = (keyword, province)
        ids = geography.validate(association) if geography is not None else {}

        if key in links:
            saved = links[key]
            if (saved["keyword"], saved["province"]) != mapping:
                raise ValueError(f"Mapping thay doi cho keyword {keyword_id}")
            if any(saved.get(name) != value for name, value in ids.items()):
                raise ValueError(f"Geography IDs changed for keyword {keyword_id}")
        else:
            links[key] = {
                "platform": observed["platform"],
                "video_id": video_id,
                "keyword_id": keyword_id,
                "keyword": keyword,
                "province": province,
                "province_role": "search_target_not_verified_video_location",
                "observation_ids": [],
                **ids,
            }

        evidence = links[key]["observation_ids"]
        if observation_id not in evidence:
            evidence.append(observation_id)

    linked_videos = {(row["platform"], row["video_id"]) for row in links.values()}
    if set(latest) - linked_videos:
        raise ValueError("Co video khong co lien ket keyword")

    comment_counts = defaultdict(int)
    for comment in comments.values():
        comment_counts[(comment["platform"], comment["video_id"])] += 1

    videos = []
    for key in sorted(latest):
        original = latest[key][1]
        video = {
            field: value for field, value in original.items() if field != "comments"
        }

        for field in (
            "like_count",
            "comment_count",
            "share_count",
            "view_count",
        ):
            video[field] = validate_counter(
                original.get(field), field, original["video_id"]
            )

        components = [
            video["like_count"],
            video["comment_count"],
            video["share_count"],
        ]
        video["total_engagement"] = (
            sum(components) if all(value is not None for value in components) else None
        )
        video["relevance_status"] = "unreviewed"
        video["unique_collected_comment_count"] = comment_counts[key]
        videos.append(video)

    result = {
        "metadata": {
            "format_version": "tiktok-cleaned-v1",
            "source_file": str(args.input),
            "source_sha256": hashlib.sha256(source_bytes).hexdigest(),
            "observation_policy": "latest_per_platform_video",
            "comment_policy": "union_across_observations_then_deduplicate",
            "ready_for_publication": False,
            **({"geography_mapping": geography.metadata} if geography else {}),
        },
        "videos": videos,
        "associations": [links[key] for key in sorted(links)],
        "comments": [comments[key] for key in sorted(comments)],
    }

    payload = json.dumps(
        result,
        ensure_ascii=False,
        indent=2,
        allow_nan=False,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)

    with args.output.open("x", encoding="utf-8") as handle:
        handle.write(payload + "\n")

    print(
        json.dumps(
            {
                "input_observations": len(observations),
                "unique_videos": len(videos),
                "keyword_links": len(links),
                "input_comment_occurrences": comment_occurrences,
                "unique_collected_comments": len(comments),
                "videos_with_complete_engagement": sum(
                    video["total_engagement"] is not None for video in videos
                ),
                "output": str(args.output),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
