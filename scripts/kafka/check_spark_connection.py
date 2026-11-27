"""Check that Spark Structured Streaming receives the specified smoke message."""

import argparse
import json
from tempfile import TemporaryDirectory


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-server", default="kafka:9092")
    parser.add_argument(
        "--topic", choices=("weather.raw.hourly", "weather.raw.daily"), required=True
    )
    parser.add_argument("--message-id", required=True)
    parser.add_argument("--timeout-seconds", type=int, default=90)
    args = parser.parse_args()
    if args.timeout_seconds <= 0:
        parser.error("--timeout-seconds must be positive")

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.appName("weather-kafka-connectivity").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_server)
            .option("subscribe", args.topic)
            .option("startingOffsets", "earliest")
            .load()
        )
        matching_messages = source.select(
            "topic",
            "partition",
            "offset",
            F.from_json(
                F.col("value").cast("string"), "message_id STRING, event_type STRING"
            ).alias("message"),
        ).where(
            (F.col("message.message_id") == args.message_id)
            & (F.col("message.event_type") == "connectivity_check")
        )

        with TemporaryDirectory(prefix="weather-kafka-checkpoint-") as checkpoint:
            query = (
                matching_messages.writeStream.format("memory")
                .queryName("weather_kafka_smoke")
                .option("checkpointLocation", checkpoint)
                .trigger(availableNow=True)
                .start()
            )
            try:
                if not query.awaitTermination(args.timeout_seconds):
                    parser.exit(1, "Spark timed out waiting for the Kafka message\n")
                received = spark.table("weather_kafka_smoke").first()
            finally:
                query.stop()

        if received is None:
            parser.exit(1, f"Message {args.message_id} was not found in {args.topic}\n")
        print(
            json.dumps(
                {
                    "topic": received.topic,
                    "partition": received.partition,
                    "offset": received.offset,
                    "message_id": received.message.message_id,
                }
            )
        )
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
