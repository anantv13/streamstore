from confluent_kafka import Consumer
import json

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'order-consumer-group-test-1',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
}

_consumer = Consumer(consumer_config)
_consumer.subscribe(['orders'])

print("🟢 consumer is running and subscribed to orders topic")

try:
    #for _ in range(20):
    while True:
        print("⏳ Waiting for new orders...")
        msg = _consumer.poll(1.0)
        print(msg)

        if msg is None:
            continue

        if msg.error():
            print("Consumer error: {}".format(msg.error()))
            continue

        val = msg.value().decode('utf-8')
        order = json.loads(val)
        print(f'📦 Order Received: {order["quantity"]} x {order["item"]} from {order["user"]}')
        _consumer.commit(asynchronous=False)
except KeyboardInterrupt:
    print("🛑 Stopping consumer...")
finally:
    _consumer.close()
