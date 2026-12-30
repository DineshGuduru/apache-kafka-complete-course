# Part 3 — Build Your First Apache Kafka Pipeline in Python

Video walkthrough: https://www.youtube.com/watch?v=1ffVen2us0Y

## Files

- [`docker-compose.yml`](./docker-compose.yml) — Single-broker KRaft Kafka (`localhost:9092`)
- [`producer.py`](./producer.py) — Python `confluent-kafka` producer sending JSON orders to `order-events`
- [`consumer.py`](./consumer.py) — Python `confluent-kafka` consumer with manual offset commits

## Quick Start

```bash
pip install -r ../requirements.txt
docker compose up -d
python3 consumer.py   # Tab 1
python3 producer.py   # Tab 2
```
