#!/usr/bin/env python3
"""File 3: Dedicated Exponential Backoff Retry Worker (--tier 5s | --tier 30s) with pause()/poll() liveness safety."""
import argparse
import json
import random
import time
from confluent_kafka import Consumer, Producer

BROKERS = "localhost:9092,localhost:9094,localhost:9096"
MAX_RETRIES = 2
TIER_MAP = {
    "5s":  ("order-events-retry-5s",  "order-events-retry-30s", 30.0),
    "30s": ("order-events-retry-30s", "order-events-dlq",       0.0),
}


def headers_to_dict(raw_headers) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in (raw_headers or []):
        if v is None:
            continue
        out[k] = v.decode("utf-8", errors="replace") if isinstance(v, (bytes, bytearray)) else str(v)
    return out


def wait_until_ready(consumer: Consumer, msg, retry_after_ts: float, wait_state: dict) -> bool:
    """Rebalance-safe pause()/poll() loop; returns False if msg's partition was revoked during wait."""
    if retry_after_ts <= time.time():
        return True
    wait_state["pausing"] = True
    parts = consumer.assignment()
    if parts:
        consumer.pause(parts)
    try:
        while True:
            rem = retry_after_ts - time.time()
            if rem <= 0:
                break
            cur = consumer.assignment()
            if cur:
                consumer.pause(cur)
            stale = consumer.poll(min(0.5, rem))
            if stale is not None and not stale.error():
                from confluent_kafka import TopicPartition
                consumer.seek(TopicPartition(stale.topic(), stale.partition(), stale.offset()))
    finally:
        wait_state["pausing"] = False
        cur = consumer.assignment()
        if cur:
            consumer.resume(cur)
    return any(p.topic == msg.topic() and p.partition == msg.partition() for p in consumer.assignment())


def forward_safe(producer: Producer, consumer: Consumer, msg, target_topic: str, hdrs: dict[str, str]) -> None:
    delivered_ok = False
    delivery_err = None

    def on_delivery(err, _m):
        nonlocal delivered_ok, delivery_err
        if err is None:
            delivered_ok = True
        else:
            delivery_err = err

    producer.produce(
        target_topic,
        key=msg.key(),
        value=msg.value(),
        headers=[(k, v.encode("utf-8")) for k, v in hdrs.items()],
        on_delivery=on_delivery,
    )
    if producer.flush(10.0) != 0 or not delivered_ok:
        raise RuntimeError(f"Escalation to {target_topic} failed ({delivery_err})")
    consumer.commit(msg, asynchronous=False)


def main() -> None:
    ap = argparse.ArgumentParser(description="Kafka Video 5 Non-Blocking Backoff Retry Worker")
    ap.add_argument("--tier", choices=["5s", "30s"], default="5s", help="Run 1 dedicated worker process per retry tier")
    args = ap.parse_args()
    in_topic, next_topic, next_delay = TIER_MAP[args.tier]
    wait_state = {"pausing": False}
    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": f"orders-retry-worker-{args.tier}",
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
        "enable.auto.commit": False,
    })
    producer = Producer({
        "bootstrap.servers": BROKERS,
        "acks": "all",
        "enable.idempotence": True,
    })

    def on_assign(c, partitions):
        if wait_state["pausing"] and partitions:
            c.pause(partitions)

    consumer.subscribe([in_topic], on_assign=on_assign)
    print(f"[retry_worker --tier {args.tier}] Watching '{in_topic}' (next -> '{next_topic}')...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[ERROR] {msg.error()}")
                continue
            hdrs = headers_to_dict(msg.headers())
            retry_count = int(hdrs.get("retry-count", "1"))
            retry_after = float(hdrs.get("retry-after-ts", "0"))
            if not wait_until_ready(consumer, msg, retry_after, wait_state):
                print(f"⊘ Partition revoked mid-wait for offset {msg.offset()}; skipping commit safely.")
                continue
            try:
                order = json.loads(msg.value().decode("utf-8"))
                if order.get("always_fail_503"):
                    raise RuntimeError("PaymentAPI_Still_503")
                # Attempt >= 1 recovers cleanly for transient simulate_503 orders!
                consumer.commit(msg, asynchronous=False)
                print(f"✓ RECOVERED {order['order_id']} on {in_topic} (retry-count={retry_count})")
            except Exception as exc:
                hdrs["error-reason"] = f"RetryFailed:{exc}"
                if retry_count < MAX_RETRIES and next_delay > 0:
                    hdrs["retry-count"] = str(retry_count + 1)
                    hdrs["retry-after-ts"] = f"{time.time() + next_delay * random.uniform(0.8, 1.2):.3f}"
                    forward_safe(producer, consumer, msg, next_topic, hdrs)
                    print(f"↻ ESCALATED -> {next_topic} (retry-count={hdrs['retry-count']})")
                else:
                    forward_safe(producer, consumer, msg, "order-events-dlq", hdrs)
                    print(f"✗ EXHAUSTED (retry-count={retry_count} >= {MAX_RETRIES}) -> order-events-dlq")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
