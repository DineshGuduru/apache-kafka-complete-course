# Part 4 — Reliability, Idempotence, Exactly-Once (EOS) & 3-Broker KRaft Failover

Extend the Part 2 & Part 3 `~/kafka-local/` setup into a real 3-broker KRaft cluster on your laptop with zero data loss, compression codecs (`lz4`/`zstd`), Idempotence, Kafka-to-Kafka Exactly-Once Transactions (`KIP-890`), and a live Leader failover proof.

## Files

- [`docker-compose.yml`](./docker-compose.yml) — Original Part 2/3 single-broker setup (kept untouched)
- [`docker-compose-3broker.yml`](./docker-compose-3broker.yml) — 3-Broker KRaft Cluster (`:9092`, `:9094`, `:9096` + `INTERNAL :29092` + `CONTROLLER :9093`)
- [`create_topics.sh`](./create_topics.sh) — Creates `order-events` and `orders-paid` (`3` partitions, `RF=3`, `min.insync.replicas=2`)
- [`producer.py`](./producer.py) — Reliable (`acks='all'`), batched (`linger.ms=15`, `batch.size=65536`), compressed (`lz4`/`zstd`), idempotent (`enable.idempotence=True`), plus `--eos` transactional worker
- [`consumer.py`](./consumer.py) — Downstream `read_committed` consumer (auto-unpacks `lz4`/`zstd`)

## Step-by-Step Laptop Commands

```bash
# 0. Install Python client
pip install -r ../requirements.txt

# 1. Stop Part 2 single broker first so port :9092 does not clash
docker compose down

# 2. Boot the 3-broker KRaft cluster
docker compose -f docker-compose-3broker.yml up -d

# 3. Create both topics (3 partitions, RF=3, min.insync.replicas=2)
bash create_topics.sh
```

### Live Leader Failover Proof (3 Terminal Tabs)

```bash
# Tab 1 — Start consumer
python3 consumer.py --topic order-events

# Tab 2 — Stream 20 orders pinned to 1 partition (1s delay)
python3 producer.py --count 20 --delay 1.0 --key p0-test

# Tab 3 — Check Partition 0 Leader, stop it mid-stream, verify 20/20 received (0 lost, 0 dups), then auto-heal
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 --describe --topic order-events
docker stop kafka-1      # (or whichever broker leads Partition 0 in --describe)
docker exec kafka-2 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-2:29092 --describe --topic order-events
docker start kafka-1
```

### End-to-End Kafka-to-Kafka Exactly-Once (EOS) Test

```bash
# Tab 1 — Transactional worker (reads order-events -> commits orders-paid + __consumer_offsets atomically)
python3 producer.py --eos

# Tab 2 — Downstream read_committed consumer
python3 consumer.py --topic orders-paid
```
