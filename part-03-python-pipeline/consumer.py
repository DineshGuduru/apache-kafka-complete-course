from confluent_kafka import Consumer, KafkaError, KafkaException
import json
import sys


config = {
    'bootstrap.servers':  'localhost:9092',
    'group.id':           'order-processor-group',
    'client.id':          'python-consumer',
    'auto.offset.reset':  'earliest',
    'enable.auto.commit':  False,
}


consumer = Consumer(config)
consumer.subscribe(['order-events'])
print('Consumer started. Waiting for messages...')


def consume_messages():
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                print('[WAITING] No new messages...')
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f'[EOF] Reached end of partition {msg.partition()}')
                    continue
                else:
                    raise KafkaException(msg.error())
            key   = msg.key().decode('utf-8') if msg.key() else None
            value = json.loads(msg.value().decode('utf-8'))
            print(
                f'[RECEIVED] topic={msg.topic()}'
                f' | partition={msg.partition()}'
                f' | offset={msg.offset()}'
                f' | key={key}'
            )
            print(f'  Payload: {json.dumps(value, indent=2)}')
            consumer.commit(message=msg, asynchronous=False)
    except KeyboardInterrupt:
        print('\nStopped by user.')
    finally:
        consumer.close()
        print('Consumer closed cleanly.')


if __name__ == '__main__':
    consume_messages()
