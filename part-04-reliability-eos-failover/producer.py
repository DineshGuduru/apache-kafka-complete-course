#!/usr/bin/env python3
"""Apache Kafka Reliable, Batched, Compressed, Idempotent & EOS Producer (Video 4)."""
import argparse
import json
import time
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

BROKERS = "localhost:9092,localhost:9094,localhost:9096"


def run_reliable_producer(topic: str, count: int, delay: float, key: str | None, codec: str) -> None:
    conf = {
        "bootstrap.servers": BROKERS,
        "acks": "all",
        "linger.ms": 15,
        "batch.size": 65536,
        "compression.type": codec,  # 'lz4' (~3x) or 'zstd' (~4.5x)
        "enable.idempotence": True,  # Mandatory explicit setting in Python confluent-kafka
    }
    producer = Producer(conf)
    delivered = 0

    def on_delivery(err, msg):
        nonlocal delivered
        if err is not None:
            print(f"[ERROR] Delivery failed: {err}")
        else:
            delivered += 1
            print(
                f"✓ Delivered {msg.value().decode()} -> "
                f"{msg.topic()}[p{msg.partition()}] @ offset {msg.offset()} ({delivered}/{count})"
            )

    for i in range(1, count + 1):
        order_id = f"ORD-{100 + i}"
        payload = json.dumps({"order_id": order_id, "customer": f"u{i}", "amount": 50 + (i * 15)})
        msg_key = key if key else order_id
        producer.produce(topic, key=msg_key.encode(), value=payload.encode(), callback=on_delivery)
        producer.poll(0)
        if delay > 0:
            time.sleep(delay)

    producer.flush()
    print(f"Done. Total delivered: {delivered}/{count}")


def run_eos_worker() -> None:
    """Kafka-to-Kafka Exactly-Once worker: order-events -> orders-paid + __consumer_offsets."""
    c_conf = {
        "bootstrap.servers": BROKERS,
        "group.id": "pay-eos",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # Committed atomically inside Kafka transaction
    }
    p_conf = {
        "bootstrap.servers": BROKERS,
        "transactional.id": "pay-worker-1",  # Static ID (never a random UUID!)
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "lz4",
    }
    consumer = Consumer(c_conf)
    producer = Producer(p_conf)
    producer.init_transactions()
    consumer.subscribe(["order-events"])
    print("EOS worker started (order-events -> orders-paid). Press Ctrl+C to stop.")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[CONSUMER ERROR] {msg.error()}")
                continue

            order = json.loads(msg.value().decode())
            order["status"] = "PAID"
            settled = json.dumps(order).encode()

            try:
                producer.begin_transaction()
                producer.produce("orders-paid", key=msg.key(), value=settled)
                offsets = [TopicPartition(msg.topic(), msg.partition(), msg.offset() + 1)]
                producer.send_offsets_to_transaction(offsets, consumer.consumer_group_metadata())
                producer.commit_transaction()
                print(f"✓ EOS COMMIT: {order['order_id']} -> orders-paid (offset {msg.offset()} locked)")
            except KafkaException as exc:
                print(f"[TX ABORT] {exc}")
                producer.abort_transaction()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka Video 4 Reliable & EOS Producer")
    parser.add_argument("--topic", default="order-events")
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument("--delay", type=float, default=0.0, help="Seconds between messages (e.g. 1.0 for failover test)")
    parser.add_argument("--key", default=None, help="Optional fixed key (e.g. p0-test) to pin messages to 1 partition")
    parser.add_argument("--codec", default="lz4", choices=["none", "lz4", "zstd", "snappy", "gzip"])
    parser.add_argument("--eos", action="store_true", help="Run Kafka-to-Kafka Exactly-Once transaction worker")
    args = parser.parse_args()

    if args.eos:
        run_eos_worker()
    else:
        run_reliable_producer(args.topic, args.count, args.delay, args.key, args.codec)


if __name__ == "__main__":
    main()
