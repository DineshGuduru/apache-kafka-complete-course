#!/usr/bin/env python3
"""File 2: Non-Blocking Kafka Consumer Router (Transient -> retry-5s, Permanent -> DLQ)."""
import json
import random
import time
from confluent_kafka import Consumer, Producer

BROKERS = "localhost:9092,localhost:9094,localhost:9096"
MAIN_TOPIC = "order-events"
RETRY_5S_TOPIC = "order-events-retry-5s"
DLQ_TOPIC = "order-events-dlq"


class RetriableError(Exception):
    """Temporary error (e.g., Payment Gateway 503, DB timeout) safe to retry with backoff."""


def headers_to_dict(raw_headers) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in (raw_headers or []):
        if v is None:
            continue
        out[k] = v.decode("utf-8", errors="replace") if isinstance(v, (bytes, bytearray)) else str(v)
    return out


def validate_order(order: dict) -> None:
    if not isinstance(order, dict) or "order_id" not in order:
        raise ValueError("Missing required field: order_id")
    if float(order.get("amount", -1)) <= 0:
        raise ValueError(f"Invalid amount: {order.get('amount')}")


def charge_payment(order: dict, retry_count: int) -> None:
    # Local lab simulation (zero external mock server required):
    # ORD-211 carries simulate_503=True and fails ONLY on attempt 1 (retry_count == 0).
    if order.get("simulate_503") and retry_count == 0:
        raise RetriableError("PaymentAPI_503_Timeout")


def route_message(route_producer: Producer, consumer: Consumer, msg, target_topic: str, reason: str, delay_s: float = 0.0) -> None:
    """Preserves raw payload bytes & existing headers (e.g., replay-count), confirms delivery callback before sync commit."""
    hdrs = headers_to_dict(msg.headers())
    next_retry = int(hdrs.get("retry-count", "0")) + (1 if delay_s > 0 else 0)
    hdrs["retry-count"] = str(next_retry)
    hdrs["original-topic"] = hdrs.get("original-topic", msg.topic())
    hdrs["original-partition"] = hdrs.get("original-partition", str(msg.partition()))
    hdrs["original-offset"] = hdrs.get("original-offset", str(msg.offset()))
    hdrs["error-reason"] = reason
    if delay_s > 0:
        jittered = delay_s * random.uniform(0.8, 1.2)
        hdrs["retry-after-ts"] = f"{time.time() + jittered:.3f}"
    delivered_ok = False
    delivery_err = None

    def on_delivery(err, _m):
        nonlocal delivered_ok, delivery_err
        if err is None:
            delivered_ok = True
        else:
            delivery_err = err

    route_producer.produce(
        target_topic,
        key=msg.key(),
        value=msg.value(),  # Original raw bytes kept 100% untouched!
        headers=[(k, v.encode("utf-8")) for k, v in hdrs.items()],
        on_delivery=on_delivery,
    )
    remaining = route_producer.flush(10.0)
    if remaining != 0 or not delivered_ok:
        raise RuntimeError(f"Routing to {target_topic} failed ({delivery_err}); refusing to commit source offset!")
    consumer.commit(msg, asynchronous=False)


def main() -> None:
    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": "orders-router-group",
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
        "enable.auto.commit": False,
    })
    route_producer = Producer({
        "bootstrap.servers": BROKERS,
        "acks": "all",
        "enable.idempotence": True,
    })
    consumer.subscribe([MAIN_TOPIC])
    print(f"[consumer_router] Listening on '{MAIN_TOPIC}' (non-blocking retry + DLQ)...")
    processed = 0
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[CONSUMER ERROR] {msg.error()}")
                continue
            hdrs = headers_to_dict(msg.headers())
            retry_count = int(hdrs.get("retry-count", "0"))
            try:
                order = json.loads(msg.value().decode("utf-8"))
                validate_order(order)
                charge_payment(order, retry_count)
                consumer.commit(msg, asynchronous=False)
                processed += 1
                tag = " [REPLAYED ✓]" if hdrs.get("replayed-from-dlq") == "true" else ""
                print(f"✓ Processed {order['order_id']} (${order['amount']}){tag} | total={processed}")
            except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
                reason = f"MalformedJSON:{type(exc).__name__}"
                route_message(route_producer, consumer, msg, DLQ_TOPIC, reason, delay_s=0.0)
                print(f"✗ PERMANENT -> {DLQ_TOPIC} (offset {msg.offset()} | {reason})")
            except RetriableError as exc:
                route_message(route_producer, consumer, msg, RETRY_5S_TOPIC, str(exc), delay_s=5.0)
                print(f"↻ TRANSIENT -> {RETRY_5S_TOPIC} (offset {msg.offset()} | {exc})")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
