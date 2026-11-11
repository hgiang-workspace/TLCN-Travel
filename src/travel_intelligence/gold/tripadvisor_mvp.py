"""Minimal TripAdvisor Gold v2 projections from pinned Silver snapshots."""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Mapping, Sequence

from travel_intelligence.sentiment.reuse_config import sha256_fingerprint
from travel_intelligence.silver.province import (
    load_travel_geography_taxonomy,
    normalize_province,
)

GOLD_TABLES = (
    "dim_place",
    "fact_place_overview",
    "fact_place_aspect",
    "fact_place_trend",
)

REQUIRED_SILVER_SNAPSHOTS = {
    "source_record",
    "source_place",
    "source_record_place",
    "place_rating_observation",
    "place_rating_aspect_observation",
    "place_price_observation",
    "review",
    "review_sentiment",
    "review_aspect_sentiment",
    "data_quality_issue",
}

GOLD_KEYS = {
    "dim_place": ("place_id",),
    "fact_place_overview": ("place_id",),
    "fact_place_aspect": ("place_id", "aspect_code"),
    "fact_place_trend": ("place_id", "month_start"),
}

GOLD_COLUMNS = {
    "dim_place": (
        "place_id",
        "source_id",
        "place_name",
        "place_type_raw",
        "address_raw",
        "latitude",
        "longitude",
        "geo_id",
    ),
    "fact_place_overview": (
        "place_id",
        "source_rating",
        "source_rating_scale",
        "source_review_count",
        "source_rating_recorded_at_utc",
        "source_rating_time_basis",
        "eligible_review_count",
        "positive_review_count",
        "neutral_review_count",
        "negative_review_count",
        "positive_review_share",
        "neutral_review_share",
        "negative_review_share",
        "review_identity_basis",
        "gold_build_id",
    ),
    "fact_place_aspect": (
        "place_id",
        "aspect_code",
        "aspect_review_count",
        "positive_review_count",
        "neutral_review_count",
        "negative_review_count",
        "total_mention_count",
        "positive_review_share",
        "negative_review_share",
        "taxonomy_version",
        "taxonomy_mapping_fingerprint",
        "review_identity_basis",
        "gold_build_id",
    ),
    "fact_place_trend": (
        "place_id",
        "month_start",
        "eligible_review_count",
        "positive_review_count",
        "neutral_review_count",
        "negative_review_count",
        "review_time_basis",
        "review_identity_basis",
        "gold_build_id",
    ),
}


@dataclass(frozen=True)
class GoldBuildResult:
    build_id: str
    frames: Mapping[str, Any]
    row_counts: Mapping[str, int]
    payload_hashes: Mapping[str, str]
    validations: Mapping[str, Any]


def gold_build_id(snapshot_ids: Mapping[str, int], silver_build_id: str) -> str:
    if set(snapshot_ids) != REQUIRED_SILVER_SNAPSHOTS:
        raise ValueError("exactly ten Silver snapshot IDs are required")
    if any(not isinstance(value, int) or value <= 0 for value in snapshot_ids.values()):
        raise ValueError("Silver snapshot IDs must be positive integers")
    return sha256_fingerprint(
        {
            "contract_version": "tripadvisor-gold-mvp-v1",
            "silver_build_id": silver_build_id,
            "silver_snapshots": dict(sorted(snapshot_ids.items())),
        }
    )


def _silver_frame(spark: Any, table: str, snapshot_id: int, build_id: str) -> Any:
    frame = (
        spark.read.option("snapshot-id", int(snapshot_id))
        .format("iceberg")
        .load(f"travel.silver_v2.{table}")
    )
    return frame.filter(frame.silver_build_id == build_id)


def build_dim_place_geo_projection(
    spark: Any,
    *,
    source_place_snapshot_id: int,
    silver_build_id: str,
) -> Any:
    """Project approved travel ``geo_id`` values from a pinned Silver snapshot.

    This is deliberately a stage-one projection: it adds a canonical Gold
    geography key without mutating Silver or guessing unresolved locations.
    """
    from pyspark.sql import functions as F

    places = _silver_frame(
        spark, "source_place", source_place_snapshot_id, silver_build_id
    ).filter(F.col("is_current"))
    taxonomy = load_travel_geography_taxonomy()
    by_name = {item.geo_name: item.geo_id for item in taxonomy.geographies}
    raw_values = [
        row.province_raw for row in places.select("province_raw").distinct().collect()
    ]
    lookup_rows = []
    for raw in raw_values:
        normalized = normalize_province(raw)
        canonical = normalized["province_canonical"]
        geo_id = by_name.get(canonical) if canonical is not None else None
        lookup_rows.append((raw, geo_id))
    lookup_schema = "province_raw STRING, geo_id STRING"
    lookup = spark.createDataFrame(lookup_rows, lookup_schema)
    return places.join(lookup, "province_raw", "left").select("place_id", "geo_id")


def build_gold_frames(
    spark: Any, snapshot_ids: Mapping[str, int], silver_build_id: str
) -> tuple[str, Mapping[str, Any]]:
    """Build four lazy Spark frames; this function never writes them."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    build_id = gold_build_id(snapshot_ids, silver_build_id)
    silver = {
        table: _silver_frame(spark, table, snapshot_ids[table], silver_build_id)
        for table in sorted(REQUIRED_SILVER_SNAPSHOTS)
    }

    current_places = silver["source_place"].filter(F.col("is_current"))
    geo_projection = build_dim_place_geo_projection(
        spark,
        source_place_snapshot_id=snapshot_ids["source_place"],
        silver_build_id=silver_build_id,
    )
    dim_place = current_places.select(
        "place_id",
        "source_id",
        "place_name",
        "place_type_raw",
        "address_raw",
        "latitude",
        "longitude",
    ).join(geo_projection, "place_id", "left")

    source_records = silver["source_record"].select(
        "source_record_sk", "ingested_at_utc"
    )
    ratings = silver["place_rating_observation"].join(
        source_records, "source_record_sk", "inner"
    )
    rating_order = Window.partitionBy("place_id").orderBy(
        F.col("observed_at_utc").desc_nulls_last(),
        F.col("ingested_at_utc").desc(),
        F.col("source_record_sk").desc(),
    )
    latest_rating = (
        ratings.withColumn("_rank", F.row_number().over(rating_order))
        .filter(F.col("_rank") == 1)
        .select(
            "place_id",
            F.col("rating").alias("source_rating"),
            F.col("rating_scale").alias("source_rating_scale"),
            F.col("review_count").alias("source_review_count"),
            F.coalesce("observed_at_utc", "ingested_at_utc").alias(
                "source_rating_recorded_at_utc"
            ),
            F.when(F.col("observed_at_utc").isNotNull(), F.lit("observed_at_utc"))
            .otherwise(F.lit("source_record_ingested_at_utc"))
            .alias("source_rating_time_basis"),
        )
    )

    reviews = silver["review"]
    sentiments = silver["review_sentiment"]
    eligible = reviews.join(
        sentiments,
        ["review_sk", "enrichment_generation_id", "silver_build_id"],
        "inner",
    )
    sentiment_counts = eligible.groupBy("place_id").agg(
        F.countDistinct("review_sk").alias("eligible_review_count"),
        F.countDistinct(
            F.when(F.col("sentiment_label") == "positive", F.col("review_sk"))
        ).alias("positive_review_count"),
        F.countDistinct(
            F.when(F.col("sentiment_label") == "neutral", F.col("review_sk"))
        ).alias("neutral_review_count"),
        F.countDistinct(
            F.when(F.col("sentiment_label") == "negative", F.col("review_sk"))
        ).alias("negative_review_count"),
    )
    overview = (
        dim_place.select("place_id")
        .join(latest_rating, "place_id", "left")
        .join(sentiment_counts, "place_id", "left")
        .fillna(
            0,
            subset=[
                "eligible_review_count",
                "positive_review_count",
                "neutral_review_count",
                "negative_review_count",
            ],
        )
        .withColumn(
            "positive_review_share",
            F.when(
                F.col("eligible_review_count") > 0,
                F.col("positive_review_count") / F.col("eligible_review_count"),
            ),
        )
        .withColumn(
            "neutral_review_share",
            F.when(
                F.col("eligible_review_count") > 0,
                F.col("neutral_review_count") / F.col("eligible_review_count"),
            ),
        )
        .withColumn(
            "negative_review_share",
            F.when(
                F.col("eligible_review_count") > 0,
                F.col("negative_review_count") / F.col("eligible_review_count"),
            ),
        )
        .withColumn("review_identity_basis", F.lit("distinct_review_sk_occurrence"))
        .withColumn("gold_build_id", F.lit(build_id))
    )

    aspects = (
        silver["review_aspect_sentiment"]
        .alias("a")
        .join(
            reviews.select(
                "review_sk", "enrichment_generation_id", "place_id", "silver_build_id"
            ).alias("r"),
            ["review_sk", "enrichment_generation_id", "silver_build_id"],
            "inner",
        )
    )
    aspect_fact = (
        aspects.groupBy("place_id", "aspect_code")
        .agg(
            F.countDistinct("review_sk").alias("aspect_review_count"),
            F.countDistinct(
                F.when(F.col("sentiment_label") == "positive", F.col("review_sk"))
            ).alias("positive_review_count"),
            F.countDistinct(
                F.when(F.col("sentiment_label") == "neutral", F.col("review_sk"))
            ).alias("neutral_review_count"),
            F.countDistinct(
                F.when(F.col("sentiment_label") == "negative", F.col("review_sk"))
            ).alias("negative_review_count"),
            F.sum("mention_count").cast("long").alias("total_mention_count"),
            F.first("taxonomy_version", ignorenulls=True).alias("taxonomy_version"),
            F.first("taxonomy_mapping_fingerprint", ignorenulls=True).alias(
                "taxonomy_mapping_fingerprint"
            ),
        )
        .withColumn(
            "positive_review_share",
            F.col("positive_review_count") / F.col("aspect_review_count"),
        )
        .withColumn(
            "negative_review_share",
            F.col("negative_review_count") / F.col("aspect_review_count"),
        )
        .withColumn("review_identity_basis", F.lit("distinct_review_sk_occurrence"))
        .withColumn("gold_build_id", F.lit(build_id))
    )

    timed = eligible.withColumn(
        "_review_time", F.coalesce("review_created_at_utc", "event_at_utc")
    ).filter(F.col("_review_time").isNotNull())
    trend = (
        timed.withColumn(
            "month_start", F.to_date(F.date_trunc("month", "_review_time"))
        )
        .withColumn(
            "_time_basis",
            F.when(
                F.col("review_created_at_utc").isNotNull(),
                F.lit("review_created_at_utc"),
            ).otherwise(F.lit("event_at_utc_observation")),
        )
        .groupBy("place_id", "month_start")
        .agg(
            F.countDistinct("review_sk").alias("eligible_review_count"),
            F.countDistinct(
                F.when(F.col("sentiment_label") == "positive", F.col("review_sk"))
            ).alias("positive_review_count"),
            F.countDistinct(
                F.when(F.col("sentiment_label") == "neutral", F.col("review_sk"))
            ).alias("neutral_review_count"),
            F.countDistinct(
                F.when(F.col("sentiment_label") == "negative", F.col("review_sk"))
            ).alias("negative_review_count"),
            F.countDistinct("_time_basis").alias("_time_basis_count"),
            F.first("_time_basis").alias("_first_time_basis"),
        )
        .withColumn(
            "review_time_basis",
            F.when(
                F.col("_time_basis_count") == 1, F.col("_first_time_basis")
            ).otherwise(F.lit("mixed_review_created_and_observed")),
        )
        .drop("_time_basis_count", "_first_time_basis")
        .withColumn("review_identity_basis", F.lit("distinct_review_sk_occurrence"))
        .withColumn("gold_build_id", F.lit(build_id))
    )
    frames = {
        "dim_place": dim_place,
        "fact_place_overview": overview,
        "fact_place_aspect": aspect_fact,
        "fact_place_trend": trend,
    }
    return build_id, {
        table: frame.select(*GOLD_COLUMNS[table]) for table, frame in frames.items()
    }


def _jsonable(value: Any) -> Any:
    if isinstance(value, datetime):
        aware = (
            value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        )
        return aware.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("Gold payload contains a non-finite number")
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value


def payload_hash(rows: Sequence[Mapping[str, Any]], keys: Sequence[str]) -> str:
    ordered = sorted(
        (_jsonable(dict(row)) for row in rows),
        key=lambda row: tuple(str(row[key]) for key in keys),
    )
    encoded = b"".join(
        json.dumps(
            row, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode()
        + b"\n"
        for row in ordered
    )
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def validate_and_collect(build_id: str, frames: Mapping[str, Any]) -> GoldBuildResult:
    if set(frames) != set(GOLD_TABLES):
        raise ValueError("Gold frame set is incomplete")
    counts: dict[str, int] = {}
    hashes: dict[str, str] = {}
    validations: dict[str, Any] = {}
    collected: dict[str, list[dict[str, Any]]] = {}
    for table in GOLD_TABLES:
        rows = [row.asDict(recursive=True) for row in frames[table].collect()]
        collected[table] = rows
        keys = GOLD_KEYS[table]
        distinct_keys = {tuple(row[key] for key in keys) for row in rows}
        if len(distinct_keys) != len(rows):
            raise ValueError(f"duplicate Gold logical key in {table}")
        if table != "dim_place" and any(
            row.get("gold_build_id") != build_id for row in rows
        ):
            raise ValueError(f"Gold build ownership mismatch in {table}")
        counts[table] = len(rows)
        hashes[table] = payload_hash(rows, keys)
        validations[table] = {
            "row_count": len(rows),
            "distinct_keys": len(distinct_keys),
        }
    place_ids = {row["place_id"] for row in collected["dim_place"]}
    if any(
        row["geo_id"] is not None and not isinstance(row["geo_id"], str)
        for row in collected["dim_place"]
    ):
        raise ValueError("dim_place geo_id must be a string or NULL")
    for table in GOLD_TABLES[1:]:
        if any(row["place_id"] not in place_ids for row in collected[table]):
            raise ValueError(f"Gold place FK mismatch in {table}")
    for row in collected["fact_place_overview"]:
        sentiment_total = sum(
            int(row[field])
            for field in (
                "positive_review_count",
                "neutral_review_count",
                "negative_review_count",
            )
        )
        eligible = int(row["eligible_review_count"])
        if sentiment_total != eligible:
            raise ValueError("overview sentiment denominator mismatch")
        for label in ("positive", "neutral", "negative"):
            share = row[f"{label}_review_share"]
            expected = row[f"{label}_review_count"] / eligible if eligible else None
            if (expected is None and share is not None) or (
                expected is not None
                and (share is None or not math.isclose(share, expected))
            ):
                raise ValueError("overview sentiment share mismatch")
    for table in ("fact_place_aspect", "fact_place_trend"):
        for row in collected[table]:
            sentiment_total = sum(
                int(row[field])
                for field in (
                    "positive_review_count",
                    "neutral_review_count",
                    "negative_review_count",
                )
            )
            if sentiment_total != int(
                row.get("aspect_review_count", row.get("eligible_review_count"))
            ):
                raise ValueError(f"sentiment denominator mismatch in {table}")
            if table == "fact_place_aspect":
                denominator = int(row["aspect_review_count"])
                for label in ("positive", "negative"):
                    expected = row[f"{label}_review_count"] / denominator
                    if not math.isclose(row[f"{label}_review_share"], expected):
                        raise ValueError("aspect sentiment share mismatch")
    validations["reconciliation"] = {
        "eligible_review_occurrences": sum(
            int(row["eligible_review_count"])
            for row in collected["fact_place_overview"]
        ),
        "review_aspect_winners": sum(
            int(row["aspect_review_count"]) for row in collected["fact_place_aspect"]
        ),
        "trend_review_occurrences": sum(
            int(row["eligible_review_count"]) for row in collected["fact_place_trend"]
        ),
    }
    return GoldBuildResult(build_id, frames, counts, hashes, validations)


__all__ = [
    "GOLD_KEYS",
    "GOLD_COLUMNS",
    "GOLD_TABLES",
    "GoldBuildResult",
    "build_gold_frames",
    "build_dim_place_geo_projection",
    "gold_build_id",
    "payload_hash",
    "validate_and_collect",
]
