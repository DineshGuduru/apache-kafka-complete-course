from confluent_kafka import Producer
import json
import time

config = {
    'bootstrap.servers': 'localhost:9092',
    'client.id':         'python-producer',
    'acks':              'all',
    'retries':            5,
    'retry.backoff.ms':   500,
}

producer = Producer(config)


def delivery_callback(err, msg):
    if err:
        print(f'[ERROR] Message delivery failed: {err}')
    else:
        print(
            f'[OK] Delivered to topic "{msg.topic()}"'
            f' | partition {msg.partition()}'
            f' | offset {msg.offset()}'
        )


def produce_messages(topic, count=10):
    print(f'Producing {count} messages to topic: {topic}')
    for i in range(count):
        message = {
            'event_id':  i,
            'event':     'order_placed',
            'order_id':  f'ORD-{1000 + i}',
            'amount':    round(9.99 + i * 5, 2),
            'timestamp': time.time(),
        }
        producer.produce(
            topic    = topic,
            key      = str(i).encode('utf-8'),
            value    = json.dumps(message).encode('utf-8'),
            callback = delivery_callback,
        )
        producer.poll(0)
        time.sleep(1)
    producer.flush()
    print('All messages delivered.')


TOPIC = 'order-events'

if __name__ == '__main__':
    produce_messages(TOPIC, count=10)
