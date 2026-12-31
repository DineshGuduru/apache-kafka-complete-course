#!/usr/bin/env bash
set -euo pipefail

# Least-Privilege ACL Reference Script (run against a cluster with StandardAuthorizer enabled)
BOOTSTRAP_SERVER="${BOOTSTRAP_SERVER:-localhost:9092}"
COMMAND_CONFIG="${COMMAND_CONFIG:-admin-client.properties}"

echo "=== 1. Granting least-privilege WRITE access to User:orders-producer on topic order-events ==="
kafka-acls.sh \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --command-config "$COMMAND_CONFIG" \
  --add \
  --allow-principal "User:orders-producer" \
  --operation Write \
  --operation Describe \
  --topic order-events

echo "=== 2. Granting least-privilege READ access to User:orders-consumer on topic order-events & group orders-group ==="
kafka-acls.sh \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --command-config "$COMMAND_CONFIG" \
  --add \
  --allow-principal "User:orders-consumer" \
  --operation Read \
  --operation Describe \
  --topic order-events \
  --group orders-group

echo "=== 3. Listing active ACLs for order-events ==="
kafka-acls.sh \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --command-config "$COMMAND_CONFIG" \
  --list \
  --topic order-events
