"""Send a synthetic message and print the broker's acknowledgement."""

import argparse
import json


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-server", default="127.0.0.1:29092")
    parser.add_argument(
        "--topic", choices=("weather.raw.hourly", "weather.raw.daily"), required=True
    )
    parser.add_argument("--message-id", required=True)
    args = parser.parse_args()

    from kafka import KafkaProducer
    from kafka.errors import KafkaError

    message_key = args.message_id.encode("utf-8")
    message_value = json.dumps(
        {"message_id": args.message_id, "event_type": "connectivity_check"}
    ).encode("utf-8")
    try:
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap_server,
            acks="all",
            api_version_auto_timeout_ms=5_000,
            allow_auto_create_topics=False,
            max_block_ms=10_000,
        )
        try:
            result = producer.send(args.topic, key=message_key, value=message_value)
            receipt = result.get(timeout=15)
        finally:
            producer.close(timeout=5)
    except KafkaError as error:
        parser.exit(1, f"Kafka send failed: {error}\n")

    print(
        json.dumps(
            {
                "topic": receipt.topic,
                "partition": receipt.partition,
                "offset": receipt.offset,
                "message_id": args.message_id,
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
