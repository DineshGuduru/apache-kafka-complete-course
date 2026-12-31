# Apache Kafka Complete Course — Hands-On Code

Production-grade Apache Kafka examples (KRaft mode, Docker Compose, Python `confluent-kafka`, Reliability, Exactly-Once Semantics, Non-Blocking Retry & DLQ, Schema Registry & Avro, Kafka 4 Internals, Debezium CDC, Stream Processing, and Day-2 Production Ops) — organized step by step to follow along with the YouTube series.

## Course Index

| Part | Topic | Video | Folder |
| :--- | :--- | :--- | :--- |
| **Part 1** | Apache Kafka for Beginners (Architecture Explained) | [Watch on YouTube](https://www.youtube.com/watch?v=_QyRZbwrf_o) | Concept walkthrough |
| **Part 2** | Install Apache Kafka Using Docker & Docker Compose (KRaft) | [Watch on YouTube](https://www.youtube.com/watch?v=8A11dX9bpPI) | [`part-02-docker-setup/`](./part-02-docker-setup/) |
| **Part 3** | Build Your First Apache Kafka Pipeline in Python | [Watch on YouTube](https://www.youtube.com/watch?v=1ffVen2us0Y) | [`part-03-python-pipeline/`](./part-03-python-pipeline/) |
| **Part 4** | Reliability, Idempotence, Exactly-Once (EOS) & 3-Broker KRaft Failover | *Part 4 Video* | [`part-04-reliability-eos-failover/`](./part-04-reliability-eos-failover/) |
| **Part 5** | Error Handling, Non-Blocking Retry Topics & Dead Letter Queue (DLQ) | *Part 5 Video* | [`part-05-error-handling-retry-dlq/`](./part-05-error-handling-retry-dlq/) |
| **Part 6** | Schema Registry, Avro & Safe Schema Evolution | *Part 6 Video* | [`part-06-schema-registry-avro/`](./part-06-schema-registry-avro/) |
| **Part 7** | Apache Kafka 4 Internals (KIP-848, Share Groups, Compaction & Tiered Storage) | *Part 7 Video* | [`part-07-kafka4-internals/`](./part-07-kafka4-internals/) |
| **Part 8** | Kafka Connect & Debezium CDC (PostgreSQL to Kafka Pipeline) | *Part 8 Video* | [`part-08-kafka-connect-debezium-cdc/`](./part-08-kafka-connect-debezium-cdc/) |
| **Part 9** | Real-Time Stream Processing (Windows, Stateful Stores, Joins & Fraud Alerts) | *Part 9 Video* | [`part-09-stream-processing/`](./part-09-stream-processing/) |
| **Part 10** | Production Security, Monitoring (Prometheus/Grafana), Outages & MirrorMaker 2 | *Part 10 Video* | [`part-10-production-ops-security/`](./part-10-production-ops-security/) |

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with `docker compose`)
- Python 3.10+
- Install Python dependencies once:
  ```bash
  pip install -r requirements.txt
  ```

---

*Disclaimer: All views, code examples, and architecture demonstrations in this repository are strictly my own personal experience and opinions.*
