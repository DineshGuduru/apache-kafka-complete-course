#!/usr/bin/env python3
"""Part 9: Produces realistic JSON order events + a rapid high-value burst from user-fraud-99."""
import json
import random
import time
from confluent_kafka import Producer

BROKERS = "localhost:9092"
TOPIC = "order-events"
USERS = ["user-101", "user-102", "user-103", "user-104"]


def send_order(producer: Producer, order_id: str, user_id: str, amount: float) -> None:
    event = {
        "order_id": order_id,
        "user_id": user_id,
        "amount": round(amount, 2),
        "ts": int(time.time() * 1000),
    }
    producer.produce(
        TOPIC,
        key=user_id.encode("utf-8"),
        value=json.dumps(event).encode("utf-8"),
    )
    print(f"-> Sent {event}")


def main() -> None:
    producer = Producer({"bootstrap.servers": BROKERS, "acks": "all", "enable.idempotence": True})
    order_num = 900

    # 1. Stream normal customer orders
    for _ in range(8):
        order_num += 1
        user_id = random.choice(USERS)
        amount = random.uniform(25.0, 220.0)
        send_order(producer, f"ORD-{order_num}", user_id, amount)
        producer.poll(0)
        time.sleep(0.4)

    # 2. Trigger a rapid high-value fraud burst from user-fraud-99
    print("\n--- Injecting rapid high-value burst from user-fraud-99 ---")
    for burst_amount in (1800.00, 2400.00, 3100.00):
        order_num += 1
        send_order(producer, f"ORD-{order_num}", "user-fraud-99", burst_amount)
        producer.poll(0)
        time.sleep(0.2)

    producer.flush(10.0)
    print("\n✓ Finished producing order stream + fraud burst.")


if __name__ == "__main__":
    main()
