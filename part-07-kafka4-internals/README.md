# Part 7 — Apache Kafka 4 Internals (KIP-848, Share Groups, Compaction & Tiered Storage)

Hands-on exploration of Kafka 4.x internals: next-gen server-side rebalancing (**KIP-848**), queue-style **Share Groups (KIP-932)**, **Log Compaction & Tombstones**, broker `.log`/`.index`/`.timeindex` inspection, and **Tiered Storage (KIP-405)**.

## Files

- [`docker-compose.yml`](./docker-compose.yml) — Apache Kafka 4 (`apache/kafka:latest`, KRaft `:9092`) with `KAFKA_GROUP_COORDINATOR_REBALANCE_PROTOCOLS: "classic,consumer,share"`
- [`consumer.properties`](./consumer.properties) — Client config enabling `group.protocol=consumer` (KIP-848 zero-stop-the-world rebalancing)
- [`share-group.properties`](./share-group.properties) — Reference configuration for Kafka 4 Share Groups (KIP-932 per-record ack/release/reject + KIP-1191 delivery limit / DLQ reference)
- [`share_worker.py`](./share_worker.py) — Python lab comparing standard consumer group vs queue-like per-record processing with explicit acknowledgement and `group.protocol=consumer`
- [`user-profiles.properties`](./user-profiles.properties) — Log Compaction topic configuration (`cleanup.policy=compact`, `min.cleanable.dirty.ratio=0.1`, `delete.retention.ms=60000`)
- [`tiered-orders.properties`](./tiered-orders.properties) — Tiered Storage (KIP-405) topic configuration (`remote.storage.enable=true`, `local.retention.ms=86400000`, `retention.ms=2592000000`)
- [`commands.sh`](./commands.sh) — Executable walkthrough creating `user-profiles`, writing duplicate keys + tombstone (`NULL`), inspecting segment logs with `kafka-dump-log.sh`, and testing `group.protocol=consumer`

## Step-by-Step Laptop Commands

```bash
# 0. Install Python client once (from repo root)
pip install -r ../requirements.txt

# 1. Start Kafka 4 KRaft broker with classic, consumer (KIP-848), and share (KIP-932) protocols
docker compose up -d

# 2. Run the interactive compaction + segment dump + KIP-848 walkthrough
bash commands.sh

# 3. Run the Python KIP-848 / queue-style worker lab
python3 share_worker.py --mode consumer
```

## Key Concepts Covered

- **KIP-848 (`group.protocol=consumer`)**: Moves partition assignment from the client leader to the broker Group Coordinator, eliminating stop-the-world rebalances.
- **KIP-932 Share Groups**: Enables point-to-point queue semantics on Kafka topics where multiple workers share a single partition with per-record `ACCEPT`, `RELEASE`, and `REJECT` acknowledgements.
- **Log Compaction & Tombstones**: Retains at least the latest value per key; producing `value=null` (tombstone) schedules key deletion after `delete.retention.ms`.
- **KIP-405 Tiered Storage**: Decouples compute from storage by offloading closed segments to object storage (S3/GCS) while keeping hot data (`local.retention.ms`) on broker NVMe disks.

---

*Disclaimer: All views, code examples, and architecture demonstrations in this repository are strictly my own personal experience and opinions.*
