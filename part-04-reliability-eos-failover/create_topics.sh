#!/usr/bin/env bash
set -euo pipefail

for TOPIC in order-events orders-paid; do
  docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:29092 \
    --create --if-not-exists --topic "$TOPIC" \
    --partitions 3 \
    --replication-factor 3 \
    --config min.insync.replicas=2
done

echo "Created topics order-events & orders-paid (3 partitions, RF=3, min.insync.replicas=2)."
