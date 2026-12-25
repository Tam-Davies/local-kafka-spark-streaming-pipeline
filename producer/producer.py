
import json
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "test-stream"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda event: json.dumps(event).encode("utf-8"),
    acks="all",
    retries=5
)


def publish_event(event: dict):
    future = producer.send(TOPIC, value=event)
    return future.get(timeout=10)


def close_producer():
    producer.flush()
    producer.close()
