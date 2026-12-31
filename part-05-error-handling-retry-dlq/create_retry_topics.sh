#!/usr/bin/env bash
set -euo pipefail

# Retry Tier 1 (5s) & Tier 2 (30s): RF=3, min.insync.replicas=2 (same Video 4 zero-loss rule)
for TOPIC in order-events-retry-5s order-events-retry-30s; do
  docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:29092 \
    --create --if-not-exists --topic "$TOPIC" \
    --partitions 3 \
    --replication-factor 3 \
    --config min.insync.replicas=2
done

# Dead Letter Queue (DLQ): 14-day retention (1,209,600,000 ms) so weekend/holiday failures never expire
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:29092 \
  --create --if-not-exists --topic order-events-dlq \
  --partitions 3 \
  --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=1209600000

echo "Created order-events-retry-5s, order-events-retry-30s & order-events-dlq (14d retention)."
