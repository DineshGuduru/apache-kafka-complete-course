#!/usr/bin/env python3
"""Part 6: Avro SerializingProducer demonstrating v1 -> v2 evolution and v3_bad HTTP 409 rejection."""
import argparse
from pathlib import Path
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

BROKERS = "localhost:9092"
SCHEMA_REGISTRY_URL = "http://localhost:8081"
TOPIC = "order-events-avro"

HERE = Path(__file__).resolve().parent

VERSION_CONFIG = {
    "v1": (
        HERE / "order_v1.avsc",
        {"order_id": "ORD-601", "customer_id": "CUST-01", "amount": 149.99},
    ),
    "v2": (
        HERE / "order_v2.avsc",
        {
            "order_id": "ORD-602",
            "customer_id": "CUST-02",
            "amount": 299.50,
            "currency": "USD",
            "coupon_code": "KAFKA20",
        },
    ),
    "v3_bad": (
        HERE / "order_v3_bad.avsc",
        {"order_id": "ORD-603", "customer_id": "CUST-03", "total_amt": 499.00},
    ),
}


def delivery_report(err, msg) -> None:
    if err is not None:
        print(f"✗ Delivery failed: {err}")
    else:
        print(
            f"✓ Delivered key={msg.key().decode('utf-8')} to "
            f"{msg.topic()}[{msg.partition()}]@{msg.offset()}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka Part 6 Avro Schema Evolution Producer")
    parser.add_argument(
        "--version",
        choices=["v1", "v2", "v3_bad"],
        default="v1",
        help="Schema version to serialize and produce",
    )
    args = parser.parse_args()

    schema_path, payload = VERSION_CONFIG[args.version]
    schema_str = schema_path.read_text(encoding="utf-8")

    sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    avro_serializer = AvroSerializer(sr_client, schema_str)

    producer = SerializingProducer({
        "bootstrap.servers": BROKERS,
        "key.serializer": StringSerializer("utf_8"),
        "value.serializer": avro_serializer,
        "acks": "all",
        "enable.idempotence": True,
    })

    print(f"[avro_producer --version {args.version}] Producing {payload} using {schema_path.name}...")
    try:
        producer.produce(
            topic=TOPIC,
            key=payload["order_id"],
            value=payload,
            on_delivery=delivery_report,
        )
        producer.flush(10.0)
    except Exception as exc:
        print(f"✗ BLOCKED BY SCHEMA REGISTRY ({type(exc).__name__}): {exc}")


if __name__ == "__main__":
    main()
