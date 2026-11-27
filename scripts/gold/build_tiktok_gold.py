import argparse
import hashlib
import json

from scripts.smoke.spark_iceberg_smoke import build_spark


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--execute-writes", action="store_true")
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Pin snapshot đầu vào; không đọc dữ liệu thay đổi giữa chừng.
        pins = {}
        for name in ("social_content", "social_engagement"):
            table = f"travel.silver.{name}"
            snapshot = spark.sql(
                f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'"
            ).first()["snapshot_id"]

            pins[name] = int(snapshot)
            (
                spark.read.format("iceberg")
                .option("snapshot-id", str(snapshot))
                .load(table)
                .createOrReplaceTempView(name)
            )

        build_id = hashlib.sha256(
            json.dumps(
                {"version": "tiktok-gold-v1", "snapshots": pins},
                sort_keys=True,
            ).encode()
        ).hexdigest()

        joined = spark.sql("""
            SELECT
                lower(c.platform) AS platform,
                c.source_video_id,
                c.content_id,
                c.source_record_sk AS content_source_record_sk,
                e.source_record_sk AS engagement_source_record_sk,
                e.engagement_id,
                c.description,
                c.source_url,
                c.keyword_raw,
                e.observed_at_raw,
                try_cast(e.observed_at_raw AS timestamp) AS observed_at_order,
                e.view_count,
                e.like_count,
                e.comment_count_reported,
                e.share_count
            FROM social_content c
            JOIN social_engagement e
                ON c.content_id = e.content_id
            WHERE lower(c.platform) = 'tiktok'
        """)
        joined.createOrReplaceTempView("tiktok_input")

        invalid = spark.sql("""
            SELECT count(*) AS n
            FROM tiktok_input
            WHERE source_video_id IS NULL
               OR trim(source_video_id) = ''
               OR observed_at_order IS NULL
               OR like_count < 0
               OR comment_count_reported < 0
               OR share_count < 0
        """).first()["n"]

        if invalid:
            raise RuntimeError(f"Có {invalid} dòng lỗi; chưa ghi Gold")

        fact = spark.sql(f"""
            WITH ranked AS (
                SELECT *,
                    row_number() OVER (
                        PARTITION BY platform, source_video_id
                        ORDER BY observed_at_order DESC,
                                 content_id DESC,
                                 engagement_id DESC
                    ) AS rn
                FROM tiktok_input
            )
            SELECT
                platform,
                source_video_id,
                content_id,
                content_source_record_sk,
                engagement_source_record_sk,
                engagement_id,
                description,
                source_url,
                observed_at_raw,
                view_count,
                like_count,
                comment_count_reported,
                share_count,
                like_count + comment_count_reported + share_count
                    AS total_engagement,
                '{build_id}' AS gold_build_id,
                CAST({pins['social_content']} AS BIGINT)
                    AS social_content_snapshot_id,
                CAST({pins['social_engagement']} AS BIGINT)
                    AS social_engagement_snapshot_id
            FROM ranked
            WHERE rn = 1
        """)

        bridge = spark.sql(f"""
            SELECT DISTINCT
                lower(platform) AS platform,
                source_video_id,
                trim(keyword_raw) AS keyword,
                '{build_id}' AS gold_build_id,
                CAST({pins['social_content']} AS BIGINT)
                    AS social_content_snapshot_id
            FROM social_content
            WHERE lower(platform) = 'tiktok'
              AND nullif(trim(keyword_raw), '') IS NOT NULL
        """)

        targets = {
            "travel.gold_v2.fact_social_video": fact,
            "travel.gold_v2.bridge_social_video_keyword": bridge,
        }

        report = {
            "mode": "WRITE" if args.execute_writes else "PLAN",
            "gold_build_id": build_id,
            "silver_snapshots": pins,
            "row_counts": {
                table: frame.count() for table, frame in targets.items()
            },
        }

        if args.execute_writes:
            # Chỉ INITIAL: không ghi đè bảng đã tồn tại.
            for table in targets:
                if spark.catalog.tableExists(table):
                    raise RuntimeError(
                        f"{table} đã tồn tại; dừng để tránh ghi đè"
                    )

            committed = {}
            for table, frame in targets.items():
                frame.writeTo(table).using("iceberg").create()
                committed[table] = spark.sql(
                    f"SELECT snapshot_id FROM {table}.refs "
                    "WHERE name = 'main'"
                ).first()["snapshot_id"]

            report["gold_snapshots"] = committed

        print(json.dumps(report, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()