#!/usr/bin/env python3
"""Part 6: Avro DeserializingConsumer displaying the 5-byte wire-format Schema ID and decoded record."""
import struct
from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import StringDeserializer

BROKERS = "localhost:9092"
SCHEMA_REGISTRY_URL = "http://localhost:8081"
TOPIC = "order-events-avro"


class InspectingAvroDeserializer(AvroDeserializer):
    """Wraps AvroDeserializer to capture the 5-byte Confluent wire-format magic byte + Schema ID."""

    def __init__(self, schema_registry_client: SchemaRegistryClient):
        super().__init__(schema_registry_client)
        self.last_schema_id: int | None = None

    def __call__(self, data, ctx):
        if data is not None and len(data) >= 5 and data[0] == 0:
            _, self.last_schema_id = struct.unpack(">bI", data[:5])
        else:
            self.last_schema_id = None
        return super().__call__(data, ctx)


def main() -> None:
    sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    avro_deserializer = InspectingAvroDeserializer(sr_client)

    consumer = DeserializingConsumer({
        "bootstrap.servers": BROKERS,
        "group.id": "orders-avro-consumer-group",
        "auto.offset.reset": "earliest",
        "key.deserializer": StringDeserializer("utf_8"),
        "value.deserializer": avro_deserializer,
    })

    consumer.subscribe([TOPIC])
    print(f"[avro_consumer] Listening on '{TOPIC}' (Schema Registry: {SCHEMA_REGISTRY_URL})...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[CONSUMER ERROR] {msg.error()}")
                continue
            print(
                f"✓ p{msg.partition()}@{msg.offset()} | key={msg.key()} | "
                f"wire_schema_id={avro_deserializer.last_schema_id} | value={msg.value()}"
            )
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
