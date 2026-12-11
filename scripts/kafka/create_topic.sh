#!/usr/bin/env bash
set -euo pipefail

if (( $# == 0 )); then
    repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
    set -- --env-file "$repo_root/.env" -f "$repo_root/infra/compose/compose.lakehouse.yaml"
fi

for topic in weather.raw.hourly weather.raw.daily; do
    docker compose "$@" exec -T kafka /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka:9092 --create --if-not-exists \
        --topic "$topic" --partitions 1 --replication-factor 1
done
