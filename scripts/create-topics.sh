#!/bin/sh
# Create the Kafka topics (documents/contracts.md). Safe to run again: existing topics are left as they are.
# Keep names and partitions the same as modules/common/src/main/scala/starstorm/common/kafka/Topics.scala.
#
#   docker compose up -d                  runs this once Kafka is healthy (service kafka-init)
#   docker compose run --rm kafka-init    runs it again by hand

set -eu

BOOTSTRAP="${1:-kafka:29092}"
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"

for topic in github-events:6 repo-windows:6 repos-to-enrich:3 trend-alerts:3; do
  name="${topic%%:*}"
  partitions="${topic##*:}"
  "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1
done

echo "Topics on $BOOTSTRAP:"
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe | grep 'PartitionCount'
