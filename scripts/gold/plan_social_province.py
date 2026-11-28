"""Plan province-level TikTok facts; INITIAL writes require explicit build approval."""

import argparse
import json
from collections import Counter, defaultdict

from scripts.smoke.spark_iceberg_smoke import build_spark
from travel_intelligence.silver.normalization import _id
from travel_intelligence.silver.province import (
    _lookup_key,
    load_province_rules,
    load_travel_geography_taxonomy,
)

SILVER_SNAPSHOT = 4824859557089623515
GEOGRAPHY_SNAPSHOT = 8170468655259078976

SILVER_BUILD = "sha256:509fe6fbe81b75235a256176474a2191aa3bfd3d741ba51e7131ca34a836708a"

FACT_SCHEMA = """
    social_province_sk STRING NOT NULL,
    source_id STRING NOT NULL,
    target_province_raw STRING NOT NULL,
    geography_sk BIGINT,
    geo_id STRING,
    geography_mapping_status STRING NOT NULL,
    province_role STRING NOT NULL,

    collected_video_count BIGINT NOT NULL,
    relevant_video_count BIGINT NOT NULL,
    uncertain_video_count BIGINT NOT NULL,
    irrelevant_video_count BIGINT NOT NULL,
    unreviewed_video_count BIGINT NOT NULL,
    complete_relevant_video_count BIGINT NOT NULL,
    relevant_engagement_sum BIGINT,

    gold_build_id STRING NOT NULL,
    silver_build_id STRING NOT NULL,
    silver_video_snapshot BIGINT NOT NULL,
    geography_snapshot BIGINT NOT NULL,
    geography_mapping_fingerprint STRING NOT NULL,
    review_scope STRING NOT NULL
"""


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--execute-writes", action="store_true")
    parser.add_argument("--expected-build-id")
    args = parser.parse_args()

    if args.execute_writes and not args.expected_build_id:
        parser.error("Ghi Gold can --expected-build-id tu PLAN")
    rules = load_province_rules()
    taxonomy = load_travel_geography_taxonomy()
    approved_geographies = {row.geo_name: row for row in taxonomy.geographies}

    gold_build = _id(
        "tiktok-social-province-v1",
        SILVER_BUILD,
        SILVER_SNAPSHOT,
        GEOGRAPHY_SNAPSHOT,
        taxonomy.fingerprint,
        FACT_SCHEMA,
    )

    spark = build_spark()

    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.sparkContext.setLogLevel("WARN")

        videos = (
            spark.read.format("iceberg")
            .option("snapshot-id", str(SILVER_SNAPSHOT))
            .load("travel.silver_v2.tiktok_video")
            .where(f"silver_build_id = '{SILVER_BUILD}'")
        )

        dimension = (
            spark.read.format("iceberg")
            .option("snapshot-id", str(GEOGRAPHY_SNAPSHOT))
            .load("travel.gold_v2.dim_geography")
            .where("is_current = true")
        )

        dimension_by_id = {}
        geography_keys = set()

        for row in dimension.collect():
            item = row.asDict()

            if item["geo_id"] in dimension_by_id:
                raise ValueError("Trung geo_id trong dimension hien hanh")
            if item["geography_sk"] in geography_keys:
                raise ValueError("Trung geography_sk trong dimension")

            dimension_by_id[item["geo_id"]] = item
            geography_keys.add(item["geography_sk"])

        groups = defaultdict(dict)
        seen_video_keys = set()

        for row in videos.collect():
            video = row.asDict(recursive=True)
            video_key = video["video_sk"]

            if video_key in seen_video_keys:
                raise ValueError("Trung video_sk")
            seen_video_keys.add(video_key)

            observations = video["observations"]
            if not observations:
                raise ValueError("Video khong co observation")

            for observation in observations:
                if (
                    observation["observed_at_utc"] is None
                    or not observation["observation_id"]
                ):
                    raise ValueError("Observation thieu khoa/thoi gian")

            latest = max(
                observations,
                key=lambda item: (
                    item["observed_at_utc"],
                    item["observation_id"],
                ),
            )

            label = video["relevance_status"]
            if label not in {"relevant", "irrelevant", "uncertain", "unreviewed"}:
                raise ValueError(f"Nhan khong hop le: {label}")

            if video["source_video_verified"] is not False:
                raise ValueError("Review scope khac contract mo ta")

            parts = [
                latest["like_count"],
                latest["reported_comment_count"],
                latest["share_count"],
            ]

            for value in parts:
                if value is not None and (type(value) is not int or value < 0):
                    raise ValueError("Counter khong hop le")

            engagement = (
                sum(parts) if all(value is not None for value in parts) else None
            )

            provinces = set()
            for mapping in video["keyword_mappings"]:
                if mapping["province_role"] != (
                    "search_target_not_verified_video_location"
                ):
                    raise ValueError("Sai vai tro tinh muc tieu")

                province = mapping["target_province_raw"]
                if not isinstance(province, str) or not province.strip():
                    raise ValueError("Tinh muc tieu rong")

                provinces.add(province)

            # Một video chỉ xuất hiện một lần trong mỗi tỉnh.
            for province in provinces:
                groups[province][video_key] = {
                    "label": label,
                    "engagement": engagement,
                }

        if not seen_video_keys:
            raise ValueError("Khong co video trong Silver build da pin")

        output = []
        unresolved = []
        mapped_raw_names = {}

        for province in sorted(groups):
            entries = list(groups[province].values())
            labels = Counter(item["label"] for item in entries)

            complete = [
                item["engagement"]
                for item in entries
                if item["label"] == "relevant" and item["engagement"] is not None
            ]

            # Dùng bảng alias đã có trong repo, không đoán bằng substring.
            canonical_name = rules.lookup.get(_lookup_key(province))
            approved = approved_geographies.get(canonical_name)
            geo = dimension_by_id.get(approved.geo_id) if approved is not None else None

            if geo is not None:
                if (
                    geo["geo_name"] != approved.geo_name
                    or geo["geo_kind"] != approved.geo_kind
                ):
                    raise ValueError(f"Dimension khac taxonomy: {province}")

                previous = mapped_raw_names.get(geo["geo_id"])
                if previous is not None and previous != province:
                    raise ValueError(
                        "Nhieu ten tinh cung map mot geo_id; "
                        "can chot cach khu trung truoc khi tong hop"
                    )
                mapped_raw_names[geo["geo_id"]] = province
            else:
                unresolved.append(province)

            fact = {
                "social_province_sk": _id(
                    "social-province-fact-v1", gold_build, province
                ),
                "source_id": "tiktok",
                "target_province_raw": province,
                "geography_sk": geo["geography_sk"] if geo else None,
                "geo_id": geo["geo_id"] if geo else None,
                "geography_mapping_status": (
                    "matched_config_alias" if geo else "unresolved"
                ),
                "province_role": ("search_target_not_verified_video_location"),
                "collected_video_count": len(entries),
                "relevant_video_count": labels["relevant"],
                "uncertain_video_count": labels["uncertain"],
                "irrelevant_video_count": labels["irrelevant"],
                "unreviewed_video_count": labels["unreviewed"],
                "complete_relevant_video_count": len(complete),
                "relevant_engagement_sum": (sum(complete) if complete else None),
                "gold_build_id": gold_build,
                "silver_build_id": SILVER_BUILD,
                "silver_video_snapshot": SILVER_SNAPSHOT,
                "geography_snapshot": GEOGRAPHY_SNAPSHOT,
                "geography_mapping_fingerprint": taxonomy.fingerprint,
                "review_scope": "description_only_not_video_verified",
            }

            if sum(labels.values()) != fact["collected_video_count"]:
                raise ValueError("Tong nhom nhan khong khop")

            if not (
                fact["complete_relevant_video_count"]
                <= fact["relevant_video_count"]
                <= fact["collected_video_count"]
            ):
                raise ValueError("So mau khong hop le")

            output.append(fact)

        frame = spark.createDataFrame(output, schema=FACT_SCHEMA)
        row_count = frame.count()

        if row_count != len(groups):
            raise ValueError("So dong DataFrame khong khop")

        gold_snapshot = None

        if args.execute_writes:
            table = "travel.gold_v2.fact_social_province"

            if gold_build != args.expected_build_id:
                raise ValueError("Build khac PLAN; dung de kiem tra")

            if spark.catalog.tableExists(table):
                raise RuntimeError(f"{table} da ton tai; khong ghi de")

            try:
                frame.writeTo(table).using("iceberg").create()

                refs = spark.sql(
                    f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'"
                ).collect()

                if len(refs) != 1 or refs[0]["snapshot_id"] is None:
                    raise RuntimeError("Khong doc duoc Gold snapshot")

                gold_snapshot = int(refs[0]["snapshot_id"])

                actual_count = (
                    spark.read.format("iceberg")
                    .option("snapshot-id", str(gold_snapshot))
                    .load(table)
                    .count()
                )

                if actual_count != row_count:
                    raise RuntimeError("Gold snapshot count khong khop")

            except Exception:
                print(
                    json.dumps(
                        {
                            "status": "failed_or_partial",
                            "table": table,
                            "observed_snapshot": gold_snapshot,
                            "instruction": "Dung; khong xoa bang hoac tu ghi lai",
                        },
                        indent=2,
                    )
                )
                raise

        preview_fields = [
            "target_province_raw",
            "geo_id",
            "collected_video_count",
            "relevant_video_count",
            "complete_relevant_video_count",
            "relevant_engagement_sum",
        ]

        print(
            json.dumps(
                {
                    "mode": "WRITE" if args.execute_writes else "PLAN",
                    "writes_authorized": args.execute_writes,
                    "status": (
                        "written_and_spark_verified"
                        if args.execute_writes
                        else "planned"
                    ),
                    "gold_snapshot": gold_snapshot,
                    "api_pins_changed": False,
                    "trino_verified": False,
                    "target_table": "travel.gold_v2.fact_social_province",
                    "gold_build_id": gold_build,
                    "silver_build_id": SILVER_BUILD,
                    "silver_video_snapshot": SILVER_SNAPSHOT,
                    "geography_snapshot": GEOGRAPHY_SNAPSHOT,
                    "geography_mapping_fingerprint": taxonomy.fingerprint,
                    "unique_input_videos": len(seen_video_keys),
                    "province_rows": row_count,
                    "unresolved_provinces": unresolved,
                    "preview": [
                        {field: row[field] for field in preview_fields}
                        for row in output
                    ],
                },
                ensure_ascii=False,
                indent=2,
            )
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
