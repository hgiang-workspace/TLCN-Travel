"""Pure preparation for the Foody, TikTok and Vexere Silver v2 MVP.

The module deliberately contains no catalog or object-store writer.  It converts
pinned Bronze occurrences into four deterministic business datasets and can
materialize them as Spark DataFrames through an injected Spark session.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Mapping

from travel_intelligence.silver.normalization import _id, source_record_id

MULTISOURCE_TABLES = (
    "foody_place",
    "tiktok_video",
    "tiktok_comment",
    "vexere_offer",
)

TABLE_KEYS = {
    "foody_place": ("foody_place_sk",),
    "tiktok_video": ("tiktok_video_sk",),
    "tiktok_comment": ("tiktok_comment_sk",),
    "vexere_offer": ("vexere_offer_sk",),
}

# DDL strings are accepted by Spark createDataFrame and keep physical conversion
# explicit without importing PySpark into ordinary unit tests.
SPARK_SCHEMAS = {
    "foody_place": """
        foody_place_sk STRING NOT NULL,
        source_record_sk STRING NOT NULL,
        source_place_id STRING NOT NULL,
        source_url STRING NOT NULL,
        place_name STRING NOT NULL,
        place_type_raw STRING NOT NULL,
        province_raw STRING NOT NULL,
        city_raw STRING NOT NULL,
        district_raw STRING NOT NULL,
        address_raw STRING NOT NULL,
        latitude DOUBLE NOT NULL,
        longitude DOUBLE NOT NULL,
        source_rating DOUBLE,
        source_review_count BIGINT NOT NULL,
        rating_quality DOUBLE,
        rating_price DOUBLE,
        rating_service DOUBLE,
        rating_location DOUBLE,
        price_min_raw DECIMAL(18,2),
        price_max_raw DECIMAL(18,2),
        open_time_raw STRING NOT NULL,
        close_time_raw STRING NOT NULL
    """,
    "tiktok_video": """
        tiktok_video_sk STRING NOT NULL,
        source_record_sk STRING NOT NULL,
        source_video_id STRING NOT NULL,
        content_url STRING NOT NULL,
        description STRING NOT NULL,
        keyword_raw STRING NOT NULL,
        category_raw STRING NOT NULL,
        crawl_scope_province_raw STRING NOT NULL,
        hashtags ARRAY<STRING> NOT NULL,
        crawl_time_raw STRING NOT NULL,
        like_count BIGINT NOT NULL,
        reported_comment_count BIGINT NOT NULL,
        collected_comment_count BIGINT NOT NULL,
        share_count BIGINT
    """,
    "tiktok_comment": """
        tiktok_comment_sk STRING NOT NULL,
        tiktok_video_sk STRING NOT NULL,
        source_record_sk STRING NOT NULL,
        comment_ordinal BIGINT NOT NULL,
        source_comment_id_raw STRING NOT NULL,
        comment_text STRING NOT NULL
    """,
    "vexere_offer": """
        vexere_offer_sk STRING NOT NULL,
        source_record_sk STRING NOT NULL,
        source_offer_id STRING NOT NULL,
        origin_raw STRING NOT NULL,
        destination_raw STRING NOT NULL,
        operator_name_raw STRING NOT NULL,
        transport_type_raw STRING NOT NULL,
        vehicle_type_raw STRING NOT NULL,
        departure_time_raw STRING NOT NULL,
        arrival_time_raw STRING NOT NULL,
        duration_minutes INT NOT NULL,
        price_vnd DECIMAL(18,2) NOT NULL,
        crawl_date_raw STRING NOT NULL,
        crawl_date DATE NOT NULL,
        source_url STRING NOT NULL
    """,
}


@dataclass(frozen=True)
class MultiSourceBronzeRecord:
    source_id: str
    batch_id: str
    source_row_index: int
    source_record_id: str
    payload: Mapping[str, Any]

    @classmethod
    def from_bronze_row(cls, row: Any) -> MultiSourceBronzeRecord:
        """Decode one already validated Bronze v2 row without using read order."""
        if not hasattr(row, "source_row_index"):
            raise ValueError("Bronze v2 source_row_index is required")
        try:
            payload = json.loads(row.payload_json)
        except (TypeError, json.JSONDecodeError) as error:
            raise ValueError("Bronze payload_json must be valid JSON") from error
        if not isinstance(payload, dict):
            raise ValueError("Bronze payload_json must contain an object")
        return cls(
            source_id=row.source_id,
            batch_id=row.batch_id,
            source_row_index=row.source_row_index,
            source_record_id=row.source_record_id,
            payload=payload,
        )

    @property
    def source_record_sk(self) -> str:
        return source_record_id(
            self.source_id, self.batch_id, self.source_row_index
        )


@dataclass(frozen=True)
class PreparedMultiSourceRows:
    tables: Mapping[str, tuple[Mapping[str, Any], ...]]


def _required_string(payload: Mapping[str, Any], field: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} must be a non-empty string")
    return value


def _string(payload: Mapping[str, Any], field: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a string")
    return value


def _integer(payload: Mapping[str, Any], field: str, *, nullable: bool = False):
    value = payload.get(field)
    if value is None and nullable:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field} must be an integer")
    return value


def _number(payload: Mapping[str, Any], field: str, *, nullable: bool = False):
    value = payload.get(field)
    if value is None and nullable:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be numeric")
    value = float(value)
    if not math.isfinite(value):
        raise ValueError(f"{field} must be finite")
    return value


def _decimal(payload: Mapping[str, Any], field: str, *, nullable: bool = False):
    value = payload.get(field)
    if value is None and nullable:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        raise ValueError(f"{field} must be numeric")
    try:
        result = Decimal(str(value)).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError) as error:
        raise ValueError(f"{field} must be a finite decimal") from error
    if not result.is_finite():
        raise ValueError(f"{field} must be a finite decimal")
    return result


def _validate_record(record: MultiSourceBronzeRecord, expected_source: str) -> None:
    if record.source_id != expected_source:
        raise ValueError(
            f"expected source {expected_source}, received {record.source_id}"
        )
    if not record.batch_id or record.source_row_index < 0:
        raise ValueError(
            "Bronze batch identity and non-negative row index are required"
        )
    if not record.source_record_id:
        raise ValueError("Bronze source_record_id is required")


def prepare_foody_place(record: MultiSourceBronzeRecord) -> Mapping[str, Any]:
    _validate_record(record, "foody")
    payload = record.payload
    latitude = _number(payload, "lat")
    longitude = _number(payload, "lng")
    if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
        raise ValueError("Foody coordinates are outside valid ranges")
    price_min = _decimal(payload, "price_min", nullable=True)
    price_max = _decimal(payload, "price_max", nullable=True)
    if price_min is not None and price_max is not None and price_min > price_max:
        raise ValueError("Foody price_min exceeds price_max")
    source_sk = record.source_record_sk
    return {
        "foody_place_sk": _id("silver-foody-place-v1", source_sk),
        "source_record_sk": source_sk,
        "source_place_id": record.source_record_id,
        "source_url": _required_string(payload, "source_url"),
        "place_name": _required_string(payload, "name"),
        "place_type_raw": _required_string(payload, "entity_type"),
        "province_raw": _required_string(payload, "province"),
        "city_raw": _required_string(payload, "city"),
        "district_raw": _required_string(payload, "district"),
        "address_raw": _required_string(payload, "address"),
        "latitude": latitude,
        "longitude": longitude,
        "source_rating": _number(payload, "rating_avg", nullable=True),
        "source_review_count": _integer(payload, "review_count"),
        "rating_quality": _number(payload, "rating_quality", nullable=True),
        "rating_price": _number(payload, "rating_price", nullable=True),
        "rating_service": _number(payload, "rating_service", nullable=True),
        "rating_location": _number(payload, "rating_location", nullable=True),
        "price_min_raw": price_min,
        "price_max_raw": price_max,
        "open_time_raw": _string(payload, "open_time"),
        "close_time_raw": _string(payload, "close_time"),
    }


def _prepare_tiktok(record: MultiSourceBronzeRecord):
    _validate_record(record, "tiktok")
    payload = record.payload
    comments = payload.get("comments")
    if not isinstance(comments, list) or any(
        not isinstance(c, Mapping) for c in comments
    ):
        raise ValueError("comments must be an array of objects")
    hashtags = payload.get("hashtags")
    if not isinstance(hashtags, list) or any(not isinstance(v, str) for v in hashtags):
        raise ValueError("hashtags must be an array of strings")
    source_sk = record.source_record_sk
    video_sk = _id("silver-tiktok-video-v1", source_sk)
    video = {
        "tiktok_video_sk": video_sk,
        "source_record_sk": source_sk,
        "source_video_id": _required_string(payload, "video_id"),
        "content_url": _required_string(payload, "video_url"),
        "description": _string(payload, "description"),
        "keyword_raw": _string(payload, "keyword"),
        "category_raw": _string(payload, "category"),
        "crawl_scope_province_raw": _string(payload, "province"),
        "hashtags": list(hashtags),
        "crawl_time_raw": _required_string(payload, "crawl_time"),
        "like_count": _integer(payload, "like_count"),
        "reported_comment_count": _integer(payload, "comment_count"),
        "collected_comment_count": len(comments),
        "share_count": _integer(payload, "share_count", nullable=True),
    }
    comment_rows = []
    for ordinal, comment in enumerate(comments):
        comment_rows.append(
            {
                "tiktok_comment_sk": _id(
                    "silver-tiktok-comment-v1", source_sk, ordinal
                ),
                "tiktok_video_sk": video_sk,
                "source_record_sk": source_sk,
                "comment_ordinal": ordinal,
                "source_comment_id_raw": _required_string(comment, "comment_id"),
                "comment_text": _string(comment, "text"),
            }
        )
    return video, comment_rows


def prepare_vexere_offer(record: MultiSourceBronzeRecord) -> Mapping[str, Any]:
    _validate_record(record, "vexere")
    payload = record.payload
    raw_date = _required_string(payload, "crawl_date")
    try:
        crawl_date = datetime.strptime(raw_date, "%d-%m-%Y").date()
    except ValueError as error:
        raise ValueError("crawl_date must use DD-MM-YYYY") from error
    source_sk = record.source_record_sk
    return {
        "vexere_offer_sk": _id("silver-vexere-offer-v1", source_sk),
        "source_record_sk": source_sk,
        "source_offer_id": record.source_record_id,
        "origin_raw": _required_string(payload, "origin"),
        "destination_raw": _required_string(payload, "destination"),
        "operator_name_raw": _required_string(payload, "operator_name"),
        "transport_type_raw": _required_string(payload, "transport_type"),
        "vehicle_type_raw": _required_string(payload, "vehicle_type"),
        "departure_time_raw": _required_string(payload, "departure_time"),
        "arrival_time_raw": _required_string(payload, "arrival_time"),
        "duration_minutes": _integer(payload, "duration_min"),
        "price_vnd": _decimal(payload, "price_vnd"),
        "crawl_date_raw": raw_date,
        "crawl_date": crawl_date,
        "source_url": _required_string(payload, "source_url"),
    }


def prepare_multisource_rows(
    records: Iterable[MultiSourceBronzeRecord],
) -> PreparedMultiSourceRows:
    tables: dict[str, list[Mapping[str, Any]]] = {
        table: [] for table in MULTISOURCE_TABLES
    }
    source_keys: set[str] = set()
    for record in records:
        source_sk = record.source_record_sk
        if source_sk in source_keys:
            raise ValueError("duplicate Bronze occurrence identity")
        source_keys.add(source_sk)
        if record.source_id == "foody":
            tables["foody_place"].append(prepare_foody_place(record))
        elif record.source_id == "tiktok":
            video, comments = _prepare_tiktok(record)
            tables["tiktok_video"].append(video)
            tables["tiktok_comment"].extend(comments)
        elif record.source_id == "vexere":
            tables["vexere_offer"].append(prepare_vexere_offer(record))
        else:
            raise ValueError(f"unsupported Silver MVP source: {record.source_id}")
    prepared = PreparedMultiSourceRows(
        {
            table: tuple(
                sorted(values, key=lambda row: tuple(row[k] for k in TABLE_KEYS[table]))
            )
            for table, values in tables.items()
        }
    )
    validate_multisource_rows(prepared, source_keys=source_keys)
    return prepared


def validate_multisource_rows(
    rows: PreparedMultiSourceRows, *, source_keys: set[str] | None = None
) -> None:
    if set(rows.tables) != set(MULTISOURCE_TABLES):
        raise ValueError("multi-source table set is incomplete")
    for table, values in rows.tables.items():
        keys = [tuple(row[field] for field in TABLE_KEYS[table]) for row in values]
        if len(keys) != len(set(keys)):
            raise ValueError(f"duplicate logical key in {table}")
        if source_keys is not None and any(
            row["source_record_sk"] not in source_keys for row in values
        ):
            raise ValueError(f"broken source_record relationship in {table}")
    video_keys = {
        row["tiktok_video_sk"] for row in rows.tables["tiktok_video"]
    }
    if any(
        row["tiktok_video_sk"] not in video_keys
        for row in rows.tables["tiktok_comment"]
    ):
        raise ValueError("broken tiktok_video relationship in tiktok_comment")


def _jsonable(value: Any) -> Any:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("payload timestamp must be timezone-aware")
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    return value


def table_payload_hash(
    rows: Iterable[Mapping[str, Any]], key: tuple[str, ...]
) -> str:
    ordered = sorted(
        (_jsonable(dict(row)) for row in rows),
        key=lambda row: tuple(str(row[field]) for field in key),
    )
    payload = b"".join(
        json.dumps(
            row, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        + b"\n"
        for row in ordered
    )
    return "sha256:" + hashlib.sha256(payload).hexdigest()


def payload_hashes(rows: PreparedMultiSourceRows) -> Mapping[str, str]:
    validate_multisource_rows(rows)
    return {
        table: table_payload_hash(values, TABLE_KEYS[table])
        for table, values in rows.tables.items()
    }


def create_spark_dataframes(spark, rows: PreparedMultiSourceRows):
    """Create four DataFrames only; this function has no write side effects."""
    validate_multisource_rows(rows)
    return {
        table: spark.createDataFrame(list(rows.tables[table]), SPARK_SCHEMAS[table])
        for table in MULTISOURCE_TABLES
    }


__all__ = [
    "MULTISOURCE_TABLES",
    "SPARK_SCHEMAS",
    "TABLE_KEYS",
    "MultiSourceBronzeRecord",
    "PreparedMultiSourceRows",
    "create_spark_dataframes",
    "payload_hashes",
    "prepare_foody_place",
    "prepare_multisource_rows",
    "prepare_vexere_offer",
    "table_payload_hash",
    "validate_multisource_rows",
]
