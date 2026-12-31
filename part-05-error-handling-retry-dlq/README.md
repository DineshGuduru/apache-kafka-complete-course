# Part 5 — Error Handling, Non-Blocking Retry Topics & Dead Letter Queue (DLQ)

Build a production-grade non-blocking error-handling pipeline on top of the Part 4 3-broker KRaft cluster so one corrupted Poison-Pill JSON message never freezes your Kafka partition or triggers rebalance storms.

## Files

- [`docker-compose-3broker.yml`](./docker-compose-3broker.yml) — Same 3-Broker KRaft Cluster from Part 4 (`:9092`, `:9094`, `:9096`)
- [`create_topics.sh`](./create_topics.sh) — Same Part 4 base topics (`order-events`, `orders-paid`)
- [`create_retry_topics.sh`](./create_retry_topics.sh) — Creates `order-events-retry-5s`, `order-events-retry-30s`, and `order-events-dlq` (3P, RF=3, `min.insync.replicas=2`, 14-day DLQ retention)
- [`consumer_router.py`](./consumer_router.py) — Classifies Transient vs Permanent errors, preserves raw payload bytes, stamps diagnostic Kafka headers, and enforces `on_delivery` + `flush()` before sync commit
- [`retry_worker.py`](./retry_worker.py) — Exponential backoff worker (`--tier 5s` / `--tier 30s`) with ±20% jitter and rebalance-safe `consumer.pause()` + `poll(0.5)` liveness protection
- [`dlq_replay.py`](./dlq_replay.py) — Read-only `--inspect`, immutable `--patch-file` replay, `--rate 50` throttling, `replay-count` boomerang loop guard, and built-in `--seed-demo`
- [`fix_ord212.json`](./fix_ord212.json) — Example patch file mapping key `"ORD-212"` to corrected JSON for the Step 6 live replay proof

## Step-by-Step Laptop Commands

```bash
# 0. Install Python client once (from repo root)
pip install -r ../requirements.txt

# 1. Start the 3-broker KRaft cluster (if not already running from Part 4)
docker compose -f docker-compose-3broker.yml up -d

# 2. Ensure base topics + create retry & 14-day DLQ topics
bash create_topics.sh
bash create_retry_topics.sh
```

### Live 3-Tab Proof (12 Orders · 0 Blocked · 0 Lost)

```bash
# Tab 1 — Start main non-blocking consumer router
python3 consumer_router.py

# Tab 2 — Start Tier 1 (5s) retry worker
python3 retry_worker.py --tier 5s

# Tab 3 — Seed 12 mixed test orders (10 valid, 1 transient 503 ORD-211, 1 poison-pill ORD-212)
python3 dlq_replay.py --seed-demo

# Tab 3 — Inspect DLQ read-only (0 commits)
python3 dlq_replay.py --inspect

# Tab 3 — Patch immutable ORD-212 payload & replay safely
python3 dlq_replay.py --replay --patch-file fix_ord212.json --rate 50
```

---

*Disclaimer: All views, code examples, and architecture demonstrations in this repository are strictly my own personal experience and opinions.*
