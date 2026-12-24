import json
import time

from kafka import KafkaProducer
from event_generator import generate_event


producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

try:
    while True:
        event = generate_event()

        producer.send("streaming_events", value=event)

        producer.flush()

        print(f"Published: {event}")

        time.sleep(2)

except KeyboardInterrupt:
    print("Producer stopped.")

finally:
    producer.close()