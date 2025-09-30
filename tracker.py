import json
from confluent_kafka import Consumer

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'order-tracker',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_config)

consumer.subscribe(["orders"])

print("🟢 Consumer is running and subscribed to orders topic")

try: 
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("❌ Error:", msg.error())
            continue

        value = msg.value().decode('utf-8')
        try:
            order = json.loads(value)
            print(f"📦 Received order: {order.get('quantity', 'N/A')} x {order.get('item', 'N/A')} from {order.get('user', 'N/A')}")
            print(f"📋 Order ID: {order.get('order_id', 'N/A')}")
        except json.JSONDecodeError as e:
            print(f"❌ Failed to parse JSON: {e}")
            print(f"Raw message: {value}")
        except Exception as e:
            print(f"❌ Error processing message: {e}")
            print(f"Raw message: {value}")
except KeyboardInterrupt:
    print("\n 🔴 Stopping consumer")

finally:
    consumer.close()