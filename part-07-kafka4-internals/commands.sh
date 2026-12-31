#!/usr/bin/env bash
set -euo pipefail

CONTAINER="kafka4-internals"

echo "=== 1. Creating compacted topic: user-profiles ==="
docker exec "$CONTAINER" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic user-profiles \
  --partitions 3 \
  --replication-factor 1 \
  --config cleanup.policy=compact \
  --config min.cleanable.dirty.ratio=0.1 \
  --config delete.retention.ms=60000

echo "=== 2. Producing duplicate keys + tombstone (NULL) ==="
printf 'u1:{"tier":"free"}\nu2:{"tier":"pro"}\nu1:{"tier":"enterprise"}\nu2:NULL\n' | \
  docker exec -i "$CONTAINER" /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:29092 \
    --topic user-profiles \
    --property parse.key=true \
    --property key.separator=: \
    --property null.marker=NULL

echo "=== 3. Inspecting broker segment files (.log / .index / .timeindex) ==="
LOG_FILE=$(docker exec "$CONTAINER" sh -c 'ls /tmp/kraft-combined-logs/user-profiles-*/00000000000000000000.log 2>/dev/null | head -n 1' || true)
if [ -n "$LOG_FILE" ]; then
  echo "Dumping $LOG_FILE:"
  docker exec "$CONTAINER" /opt/kafka/bin/kafka-dump-log.sh \
    --files "$LOG_FILE" --print-data-log | head -n 30
else
  echo "Segment log path varies by broker log.dirs; inspect via docker exec $CONTAINER find / -name '*.log'"
fi

echo "=== 4. Testing KIP-848 group.protocol=consumer ==="
docker exec "$CONTAINER" /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 \
  --topic user-profiles \
  --group orders-kip848-cli \
  --consumer-property group.protocol=consumer \
  --from-beginning \
  --max-messages 4 \
  --property print.key=true \
  --timeout-ms 5000 || true

echo "=== 5. Describing KIP-848 Consumer Group ==="
docker exec "$CONTAINER" /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 \
  --describe --group orders-kip848-cli || true
