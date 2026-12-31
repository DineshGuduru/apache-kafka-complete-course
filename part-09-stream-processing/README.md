# Part 9 — Real-Time Stream Processing (Windows, Stateful Stores & Fraud Alerts)

Build a stateful stream processing pipeline in pure Python using **Quix Streams** (backed by local **RocksDB** state stores + Kafka changelog topics) to compute 5-minute tumbling revenue windows and detect real-time high-value fraud bursts.

## Files

- [`docker-compose.yml`](./docker-compose.yml) — Clean Apache Kafka (KRaft `:9092`) ready for local stream processing
- [`produce_orders.py`](./produce_orders.py) — Streams realistic JSON order events (`order_id`, `user_id`, `amount`, `ts`) to `order-events`, including a rapid high-value burst from `user-fraud-99`
- [`stream_orders.py`](./stream_orders.py) — `quixstreams.Application` computing 5-minute tumbling revenue windows (`revenue-5m`) and flagging rapid high-value fraud spikes (`fraud-alerts`)

## Step-by-Step Laptop Commands

```bash
# 0. Install dependencies once (from repo root)
pip install -r ../requirements.txt

# 1. Start local Kafka (KRaft)
docker compose up -d

# 2. Tab 1 — Start the stateful Quix Streams processor
python3 stream_orders.py

# 3. Tab 2 — Produce live orders + fraud burst
python3 produce_orders.py
```

## Stream Processing Engine Comparison

| Engine | Language | State Store | Best Fit |
| :--- | :--- | :--- | :--- |
| **Quix Streams** | Python | Embedded RocksDB + Kafka changelog | Python / Data Engineering teams wanting stateful windows without JVM overhead |
| **Kafka Streams** | Java / Scala | Embedded RocksDB + Kafka changelog | JVM microservices tightly coupled to Kafka |
| **Apache Flink** | Java / Python / SQL | Managed RocksDB + distributed checkpoints | Ultra-low-latency, massive-scale complex event processing & multi-source joins |
| **Spark Structured Streaming** | Python / Scala / SQL | Micro-batch / RocksDB state store | Teams already standardized on Lakehouse (Delta/Iceberg) batch + streaming |

---

*Disclaimer: All views, code examples, and architecture demonstrations in this repository are strictly my own personal experience and opinions.*
