#!/usr/bin/env python3
"""Apache Kafka read_committed Consumer (Video 4 — auto-unpacks lz4/zstd)."""
import argparse
from confluent_kafka import Consumer

BROKERS = "localhost:9092,localhost:9094,localhost:9096"


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka Video 4 read_committed Consumer")
    parser.add_argument("--topic", default="order-events", help="Topic to read (order-events or orders-paid)")
    parser.add_argument("--group", default="fulfillment-service")
    args = parser.parse_args()

    conf = {
        "bootstrap.servers": BROKERS,
        "group.id": args.group,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",  # Mandatory for EOS downstream consumers!
    }
    consumer = Consumer(conf)
    consumer.subscribe([args.topic])
    print(f"Subscribed to '{args.topic}' (group={args.group}, isolation.level=read_committed)...")

    received = 0
    seen_ids = set()
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[ERROR] {msg.error()}")
                continue
            received += 1
            val = msg.value().decode()
            dup_flag = " [DUP!]" if val in seen_ids else ""
            seen_ids.add(val)
            print(
                f"✓ [{received}] p{msg.partition()}@{msg.offset()} | {val}{dup_flag} "
                f"(unique={len(seen_ids)})"
            )
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        print(f"Stopped. Received: {received} | Unique: {len(seen_ids)} | Dups: {received - len(seen_ids)}")


if __name__ == "__main__":
    main()
