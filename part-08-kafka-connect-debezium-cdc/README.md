# Part 8 — Kafka Connect & Debezium CDC (PostgreSQL WAL to Kafka)

Stream every `INSERT`, `UPDATE`, and `DELETE` from PostgreSQL 16 into Apache Kafka in real time using Debezium Change Data Capture (CDC) via Logical Replication (`wal_level=logical` + `pgoutput`), plus Single Message Transforms (SMTs) and Sink Connector Dead Letter Queues.

## Files

- [`docker-compose.yml`](./docker-compose.yml) — Apache Kafka (KRaft `:9092`), PostgreSQL 16 (`wal_level=logical`, DB `orderflow`), and Debezium Kafka Connect (`quay.io/debezium/connect:3.0`, REST API `:8083`)
- [`init-orders.sql`](./init-orders.sql) — Creates `public.orders`, enables `REPLICA IDENTITY FULL`, and inserts 2 seed rows
- [`register-postgres.json`](./register-postgres.json) — Debezium PostgreSQL Source Connector config (`pgoutput`, `topic.prefix: "orderflow"`, `table.include.list: "public.orders"`)
- [`connector-smt-chain.json`](./connector-smt-chain.json) — Debezium Source Connector with SMT chain: `ExtractNewRecordState` (unwrap) + `MaskField` (mask `customer_email` PII) + `RegexRouter`
- [`s3-warehouse-sink-dlq.json`](./s3-warehouse-sink-dlq.json) — Production Sink Connector reference with `errors.tolerance: "all"`, `errors.deadletterqueue.topic.name: "connect-orders-dlq"`, and error context headers
- [`commands.sh`](./commands.sh) — Registers `register-postgres.json`, runs live `INSERT`, `UPDATE`, and `DELETE` statements against PostgreSQL, and consumes live CDC events from `orderflow.public.orders`

## Step-by-Step Laptop Commands

```bash
# 1. Start Kafka, PostgreSQL 16 (logical WAL), and Debezium Connect
docker compose up -d

# 2. Wait for Kafka Connect REST API (:8083) to be ready
curl -s http://localhost:8083/connectors
echo ""

# 3. Register connector, run live INSERT / UPDATE / DELETE, and watch CDC events
bash commands.sh
```

## Outbox Pattern Summary

When a microservice must atomically update its database **and** publish an event to Kafka (avoiding dual-write inconsistency):
1. Write the domain change (e.g., `orders`) **and** an event row into an `outbox` table inside the **same local DB transaction**.
2. Let Debezium tail PostgreSQL's WAL for `public.outbox` and publish reliably to Kafka (using Debezium's `EventRouter` SMT).
3. Zero dual writes, zero lost events, and guaranteed transactional consistency.

---

*Disclaimer: All views, code examples, and architecture demonstrations in this repository are strictly my own personal experience and opinions.*
