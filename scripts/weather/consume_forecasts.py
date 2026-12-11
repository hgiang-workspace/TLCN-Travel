"""Read the two raw weather topics and apply forecasts in PostgreSQL."""

from __future__ import annotations

import json
import logging
import math
import os
import struct
from collections import defaultdict
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from travel_intelligence.ingestion.openmeteo_forecast import (
    DAILY_FIELDS,
    HOURLY_FIELDS,
    VIETNAM,
)

LOGGER = logging.getLogger(__name__)
FIELDS = {"hourly": HOURLY_FIELDS, "daily": DAILY_FIELDS}
METRIC_COLUMNS = {
    "hourly": {"temperature_2m": "temperature_2m", "rain": "precipitation"},
    "daily": {
        "temperature_2m_max": "temperature_2m_max",
        "temperature_2m_min": "temperature_2m_min",
        "rain_sum": "precipitation_sum",
        "wind_speed_10m_max": "wind_speed_10m_max",
    },
}
PERIOD = {"hourly": "forecast_time", "daily": "forecast_date"}
CHECKPOINT_ROOT = Path("/var/lib/weather-checkpoints")


def timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("timestamp has no UTC offset")
    return parsed.astimezone(UTC)


def real_metric(value: Any, field: str) -> float | None:
    if value is None:
        return None
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError(f"invalid number for {field}")
    return struct.unpack("!f", struct.pack("!f", value))[0]


def parse_forecast(row: Any, dataset: str) -> dict[str, Any] | None:
    payload = json.loads(bytes(row["value"]))
    if not isinstance(payload, dict):
        raise ValueError("expected a JSON object")
    if payload.get("event_type") == "connectivity_check":
        return None
    if payload.get("event_type") != "weather_forecast":
        raise ValueError("unsupported event_type")
    version = payload.get("schema_version")
    if type(version) is not int or version != 1:
        raise ValueError("unsupported schema_version")

    city_id = payload["city_id"]
    if not isinstance(city_id, str) or not city_id.strip():
        raise ValueError("empty or invalid city_id")
    raw_period = payload[PERIOD[dataset]]
    key = bytes(row["key"]).decode("utf-8")
    if key != f"{city_id}|{raw_period}":
        raise ValueError("Kafka key does not match forecast")
    period = (
        timestamp(raw_period) if dataset == "hourly" else date.fromisoformat(raw_period)
    )
    if dataset == "hourly" and (period.minute or period.second or period.microsecond):
        raise ValueError("forecast_time is not hour-aligned")
    event_id = payload["event_id"]
    if not isinstance(event_id, str):
        raise ValueError("invalid event_id")

    return {
        "city_id": city_id,
        "period": period,
        "fetched_at": timestamp(payload["fetched_at"]),
        "event_id": str(UUID(event_id)),
        "metrics": {
            field: real_metric(payload[field], field) for field in FIELDS[dataset]
        },
        "topic": row["topic"],
        "partition": row["partition"],
        "offset": row["offset"],
    }


def log_message(record: Any, reason: str) -> None:
    LOGGER.warning(
        "%s topic=%s partition=%s offset=%s",
        reason,
        record["topic"],
        record["partition"],
        record["offset"],
    )


def latest_forecasts(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped = defaultdict(list)
    for record in records:
        grouped[(record["city_id"], record["period"], record["fetched_at"])].append(
            record
        )

    latest = {}
    for (city_id, period, fetched_at), group in grouped.items():
        first = group[0]
        conflict = any(record["metrics"] != first["metrics"] for record in group[1:])
        same_partition = all(
            record["partition"] == first["partition"] for record in group
        )
        if conflict:
            for record in group:
                log_message(
                    record, "conflicting forecast for the same key and fetched_at"
                )
        if same_partition:
            winner = max(group, key=lambda record: record["offset"])
        elif conflict:
            winner = None
        else:
            winner = min(group, key=lambda record: record["event_id"])

        key = (city_id, period)
        if key not in latest or fetched_at > latest[key][0]:
            latest[key] = (fetched_at, winner)
    return [winner for _, winner in latest.values() if winner is not None]


def batch_forecasts(batch: Any, dataset: str, today: date) -> list[dict[str, Any]]:
    records = []
    expired = 0
    for row in batch.select(
        "key", "value", "topic", "partition", "offset"
    ).toLocalIterator():
        try:
            record = parse_forecast(row, dataset)
        except (
            ValueError,
            TypeError,
            KeyError,
            OverflowError,
            RecursionError,
        ) as error:
            log_message(row, f"invalid weather message: {error}")
            continue
        if record is None:
            continue
        period = record["period"]
        if (
            period.astimezone(VIETNAM).date() < today
            if dataset == "hourly"
            else period <= today
        ):
            expired += 1
            continue
        records.append(record)
    if expired:
        LOGGER.info("Skipped %s expired %s forecasts", expired, dataset)
    return records


def upsert_sql(dataset: str, metric_columns: tuple[str, ...]) -> tuple[str, str]:
    table = f"weather_streaming.{dataset}_forecast"
    period = PERIOD[dataset]
    period_type = "timestamptz" if dataset == "hourly" else "date"
    columns = (*metric_columns, "event_id", "fetched_at")
    values = ", ".join(
        [
            f"CAST(? AS {period_type})",
            *["CAST(? AS real)"] * len(metric_columns),
            "?",
            "CAST(? AS timestamptz)",
        ]
    )
    assignments = ", ".join(f"{column} = EXCLUDED.{column}" for column in columns)
    differences = " OR ".join(
        f"{column} IS DISTINCT FROM CAST(? AS real)" for column in metric_columns
    )
    return (
        f"""
        INSERT INTO {table} AS existing
            (city_id, {period}, {", ".join(columns)}, processed_at)
        VALUES (?, {values}, CURRENT_TIMESTAMP)
        ON CONFLICT (city_id, {period}) DO UPDATE
        SET {assignments}, processed_at = CURRENT_TIMESTAMP
        WHERE existing.fetched_at IS NULL OR EXCLUDED.fetched_at > existing.fetched_at
        """,
        f"""
        SELECT 1 FROM {table}
        WHERE city_id = ? AND {period} = CAST(? AS {period_type})
            AND fetched_at = CAST(? AS timestamptz)
            AND ({differences})
        """,
    )


def bind(statement: Any, *values: Any) -> None:
    for index, value in enumerate(values, start=1):
        statement.setString(index, str(value) if value is not None else None)


def write_batch(
    spark: Any, batch: Any, batch_id: int, dataset: str, mapping: dict[str, str]
) -> None:
    records = batch_forecasts(batch, dataset, datetime.now(VIETNAM).date())
    if not records:
        return

    jvm = spark.sparkContext._jvm
    properties = jvm.java.util.Properties()
    properties.setProperty("user", os.environ["ICEBERG_DB_USER"])
    properties.setProperty("password", os.environ["ICEBERG_DB_PASSWORD"])
    properties.setProperty("connectTimeout", "5")
    properties.setProperty("socketTimeout", "30")
    with closing(
        jvm.org.postgresql.Driver().connect(
            "jdbc:postgresql://postgres:5432/weather_streaming", properties
        )
    ) as connection:
        connection.setAutoCommit(False)
        applied = 0
        try:
            with closing(connection.createStatement()) as statement:
                with closing(
                    statement.executeQuery(
                        "SELECT city_id FROM weather_streaming.cities"
                    )
                ) as result:
                    city_ids = set()
                    while result.next():
                        city_ids.add(result.getString(1))

            valid = []
            for record in records:
                if record["city_id"] in city_ids:
                    valid.append(record)
                else:
                    log_message(record, "invalid weather message: unknown city_id")

            upsert, conflict = upsert_sql(dataset, tuple(mapping.values()))
            with (
                closing(connection.prepareStatement(upsert)) as insert,
                closing(connection.prepareStatement(conflict)) as check,
            ):
                for record in latest_forecasts(valid):
                    key = (record["city_id"], record["period"])
                    metrics = tuple(record["metrics"][field] for field in mapping)
                    bind(
                        insert, *key, *metrics, record["event_id"], record["fetched_at"]
                    )
                    changed = insert.executeUpdate()
                    applied += changed
                    if changed == 0:
                        bind(check, *key, record["fetched_at"], *metrics)
                        with closing(check.executeQuery()) as result:
                            if result.next():
                                log_message(
                                    record,
                                    "stored forecast conflict at same fetched_at",
                                )
            connection.commit()
        except Exception:
            try:
                connection.rollback()
            except Exception:
                LOGGER.warning("PostgreSQL rollback failed", exc_info=True)
            raise
    LOGGER.info("dataset=%s batch=%s applied=%s", dataset, batch_id, applied)


def run_consumer(mappings: dict[str, dict[str, str]]) -> None:
    from pyspark.sql import SparkSession

    from travel_intelligence.common.spark import configure_spark_builder

    if not CHECKPOINT_ROOT.is_dir() or not os.access(CHECKPOINT_ROOT, os.W_OK):
        raise RuntimeError(f"Mount a writable checkpoint volume at {CHECKPOINT_ROOT}")

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    builder = SparkSession.builder.appName("weather-postgres-consumer")
    spark = (
        configure_spark_builder(builder)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    queries = []
    try:
        for dataset, mapping in mappings.items():
            source = (
                spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", "kafka:9092")
                .option("subscribe", f"weather.raw.{dataset}")
                .option("startingOffsets", "earliest")
                .option("failOnDataLoss", "true")
                .option("maxOffsetsPerTrigger", 2000)
                .load()
            )
            query = (
                source.writeStream.queryName(f"weather_{dataset}")
                .option("checkpointLocation", (CHECKPOINT_ROOT / dataset).as_uri())
                .trigger(processingTime="60 seconds")
                .foreachBatch(
                    lambda batch, batch_id, dataset=dataset, mapping=mapping: (
                        write_batch(spark, batch, batch_id, dataset, mapping)
                    )
                )
                .start()
            )
            queries.append(query)
        spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    run_consumer(METRIC_COLUMNS)
