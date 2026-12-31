# Part 6 — Schema Registry, Avro & Safe Schema Evolution

Enforce data contracts at produce time using Confluent Schema Registry + Apache Avro so breaking schema changes are rejected with HTTP 409 *before* corrupted records ever enter Kafka.

## Files

- [`docker-compose.yml`](./docker-compose.yml) — Single-broker Apache Kafka (KRaft `:9092` / `INTERNAL://kafka:29092`) + Confluent Schema Registry (`:8081`)
- [`order_v1.avsc`](./order_v1.avsc) — Initial `OrderEvent` Avro schema (`order_id`, `customer_id`, `amount`)
- [`order_v2.avsc`](./order_v2.avsc) — Backward-compatible evolution adding optional `currency` and `coupon_code` (with `"default": null`)
- [`order_v3_bad.avsc`](./order_v3_bad.avsc) — Intentionally breaking schema renaming `amount` → `total_amt` (rejected with HTTP 409 under `BACKWARD` compatibility)
- [`avro_producer.py`](./avro_producer.py) — `SerializingProducer` + `SchemaRegistryClient` + `AvroSerializer` supporting `--version v1 | v2 | v3_bad`
- [`avro_consumer.py`](./avro_consumer.py) — `DeserializingConsumer` + `AvroDeserializer` reading `order-events-avro` and printing the 5-byte wire-format Schema ID + decoded dict

## Step-by-Step Laptop Commands

```bash
# 0. Install dependencies once (from repo root)
pip install -r ../requirements.txt

# 1. Start Kafka (KRaft) + Confluent Schema Registry
docker compose up -d

# 2. Verify Schema Registry is healthy
curl -s http://localhost:8081/subjects
echo ""
```

### Live Schema Evolution & 409 Rejection Proof

```bash
# Tab 1 — Start Avro consumer
python3 avro_consumer.py

# Tab 2 — Produce v1 event (registers Schema ID 1)
python3 avro_producer.py --version v1

# Tab 2 — Produce backward-compatible v2 event (evolves cleanly to Schema ID 2)
python3 avro_producer.py --version v2

# Tab 2 — Attempt breaking v3_bad event (blocked with HTTP 409 Incompatible Schema BEFORE hitting Kafka!)
python3 avro_producer.py --version v3_bad

# Inspect registered subjects & versions
curl -s http://localhost:8081/subjects/order-events-avro-value/versions
echo ""
```

---

*Disclaimer: All views, code examples, and architecture demonstrations in this repository are strictly my own personal experience and opinions.*
