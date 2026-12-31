#!/usr/bin/env python3
"""Part 7: Kafka 4 KIP-848 Consumer Group & Queue-Style Per-Record Acknowledgement Lab."""
import argparse
import json
import time
from confluent_kafka import Consumer, Producer

BROKERS = "localhost:9092"
TOPIC = "user-profiles"


def seed_sample_profiles() -> None:
    p = Producer({"bootstrap.servers": BROKERS, "acks": "all"})
    events = [
        ("u-101", {"user_id": "u-101", "tier": "free", "city": "Hyderabad"}),
        ("u-102", {"user_id": "u-102", "tier": "pro", "city": "Bengaluru"}),
        ("u-101", {"user_id": "u-101", "tier": "enterprise", "city": "Hyderabad"}),
    ]
    for key, val in events:
        p.produce(TOPIC, key=key.encode("utf-8"), value=json.dumps(val).encode("utf-8"))
    # Tombstone record (value=None) marks key u-102 for compaction deletion
    p.produce(TOPIC, key=b"u-102", value=None)
    p.flush(10.0)
    print(f"✓ Seeded {len(events)} updates + 1 tombstone into '{TOPIC}'.")


def run_worker(mode: str) -> None:
    """
    Demonstrates:
      - mode='consumer': Standard consumer group using Kafka 4 KIP-848 (`group.protocol=consumer`)
      - mode='queue-sim': Queue-style per-record explicit ack/release/reject pattern (KIP-932 mental model)
    """
    cfg = {
        "bootstrap.servers": BROKERS,
        "group.id": f"part7-{mode}-group",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "group.protocol": "consumer",
    }
    consumer = Consumer(cfg)
    consumer.subscribe([TOPIC])
    print(f"[share_worker --mode {mode}] Listening on '{TOPIC}' (group.protocol=consumer)...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[ERROR] {msg.error()}")
                continue
            key = (msg.key() or b"").decode("utf-8", errors="replace")
            if msg.value() is None:
                print(f"⚰ TOMBSTONE key={key} p{msg.partition()}@{msg.offset()} (marked for log compaction delete)")
                consumer.commit(msg, asynchronous=False)
                continue

            raw = msg.value().decode("utf-8", errors="replace")
            try:
                record = json.loads(raw)
                # Explicit per-record processing & acknowledgement
                # In Kafka 4 Share Groups (KIP-932), each record is individually ACKed:
                #   ACCEPT  -> processed successfully
                #   RELEASE -> transient failure, unlock for another worker
                #   REJECT  -> permanent poison pill, archive / route to DLQ (KIP-1191)
                action = "ACCEPT"
                consumer.commit(msg, asynchronous=False)
                print(f"✓ [{action}] p{msg.partition()}@{msg.offset()} key={key} value={record}")
            except json.JSONDecodeError:
                print(f"✗ [REJECT -> DLQ] p{msg.partition()}@{msg.offset()} key={key} malformed={raw}")
                consumer.commit(msg, asynchronous=False)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


def main() -> None:
    ap = argparse.ArgumentParser(description="Kafka 4 KIP-848 & Share Group Per-Record Worker Lab")
    ap.add_argument("--seed", action="store_true", help="Produce sample user-profiles + tombstone")
    ap.add_argument("--mode", choices=["consumer", "queue-sim"], default="consumer")
    args = ap.parse_args()
    if args.seed:
        seed_sample_profiles()
        time.sleep(0.5)
    run_worker(args.mode)


if __name__ == "__main__":
    main()
