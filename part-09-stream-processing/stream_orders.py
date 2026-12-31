#!/usr/bin/env python3
"""Part 9: Stateful Stream Processing with Quix Streams (5m Tumbling Revenue Windows + Fraud Alerts)."""
from datetime import timedelta
from quixstreams import Application

BROKERS = "localhost:9092"
FRAUD_WINDOW_THRESHOLD = 5000.0


def main() -> None:
    app = Application(
        broker_address=BROKERS,
        consumer_group="orders-stream-processor",
        auto_offset_reset="earliest",
    )

    orders_topic = app.topic("order-events", value_deserializer="json")
    revenue_topic = app.topic("revenue-5m", value_serializer="json")
    fraud_topic = app.topic("fraud-alerts", value_serializer="json")

    sdf = app.dataframe(orders_topic)

    # Branch 1: 5-minute tumbling window summing order revenue per user key (RocksDB state store)
    windowed = (
        sdf.apply(lambda row: float(row["amount"]))
        .tumbling_window(timedelta(minutes=5))
        .sum()
        .current()
    )

    revenue_sdf = windowed.apply(
        lambda val, key, timestamp, headers: {
            "user_id": key.decode("utf-8") if isinstance(key, (bytes, bytearray)) else str(key),
            "window_start": val["start"],
            "window_end": val["end"],
            "total_revenue": round(float(val["value"]), 2),
        },
        metadata=True,
    )
    revenue_sdf = revenue_sdf.update(lambda row: print(f"[revenue-5m] {row}"))
    revenue_sdf.to_topic(revenue_topic)

    # Branch 2: Real-time fraud alert when 5-minute rolling user spend exceeds $5,000
    fraud_sdf = revenue_sdf.filter(lambda row: row["total_revenue"] >= FRAUD_WINDOW_THRESHOLD)
    fraud_sdf = fraud_sdf.apply(
        lambda row: {
            "alert": "HIGH_VELOCITY_FRAUD_SPIKE",
            "user_id": row["user_id"],
            "window_total": row["total_revenue"],
            "threshold": FRAUD_WINDOW_THRESHOLD,
        }
    )
    fraud_sdf = fraud_sdf.update(lambda alert: print(f"🚨 [fraud-alerts] {alert}"))
    fraud_sdf.to_topic(fraud_topic)

    print("[stream_orders] Starting Quix Streams processor (order-events -> revenue-5m & fraud-alerts)...")
    app.run(sdf)


if __name__ == "__main__":
    main()
