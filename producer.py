from confluent_kafka import Producer
import uuid
import json

_producer_config={
    'bootstrap.servers': 'localhost:9092',
}
producer = Producer(_producer_config)

def delivery_report(err, msg):
    if err is not None:
        print('Message delivery failed: {}'.format(err))
    else:
        print('Message delivered to {} [{}] {}'.format(msg.topic(), msg.partition(), msg.offset()))
        print(f"Delivered {msg.value().decode('utf-8')}")

_order={
    'order_id': str(uuid.uuid4()),
    'user': "Anant",
    'item': "Mahindra Scorpio-N",
    'quantity': 1
}

value= json.dumps(_order).encode('utf-8')
producer.produce(topic='orders', 
                 value=value,
                 callback=delivery_report)

producer.flush()

