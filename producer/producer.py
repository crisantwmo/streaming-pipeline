"""
Simulates a clickstream: random users browsing pages of an e-commerce site.
Sends JSON events to the Kafka/Redpanda topic 'clickstream_events'.
"""
import json
import random
import time
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer

fake = Faker()

TOPIC = "clickstream_events"
BOOTSTRAP_SERVERS = ["localhost:19092"]

PAGES = ["/home", "/products", "/product/123", "/cart", "/checkout", "/search"]
EVENT_TYPES = ["page_view", "click", "add_to_cart", "purchase"]

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


def build_event():
    return {
        "user_id": fake.uuid4(),
        "page": random.choice(PAGES),
        "event_type": random.choices(
            EVENT_TYPES, weights=[50, 30, 15, 5]  # purchases are rarer
        )[0],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def main():
    print(f"Producing events to topic '{TOPIC}' on {BOOTSTRAP_SERVERS}...")
    print("Press Ctrl+C to stop.\n")
    try:
        while True:
            event = build_event()
            producer.send(TOPIC, value=event)
            print(f"sent -> {event}")
            time.sleep(random.uniform(0.2, 1.0))
    except KeyboardInterrupt:
        print("\nStopping producer.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
