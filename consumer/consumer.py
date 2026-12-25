
import json

from kafka import KafkaConsumer
from kafka.errors import KafkaError

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "test-stream"


def create_consumer():
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="customer-consumer-group",
        auto_offset_reset="earliest",
        enable_auto_commit=True
    )


def main():
    consumer = create_consumer()

    print(f"Listening for events on {TOPIC}...")

    try:
        for message in consumer:
            try:
                event = json.loads(message.value.decode("utf-8"))

                if event.get("event_type") != "customer_registered":
                    print(f"Skipping unrelated event: {event}")
                    continue

                customer = event.get("customer", {})

                required_fields = [
                    "full_name",
                    "email",
                    "phone",
                    "city"
                ]

                if not all(customer.get(field) for field in required_fields):
                    print("Invalid customer event: missing required fields")
                    continue

                print("\n--- CUSTOMER EVENT RECEIVED ---")
                print(json.dumps(event, indent=4))
                print(f"Partition: {message.partition}")
                print(f"Offset: {message.offset}")

            except (json.JSONDecodeError, UnicodeDecodeError):
                print(f"Skipping non-JSON message at offset {message.offset}")

    except KeyboardInterrupt:
        print("\nConsumer stopped.")

    except KafkaError as error:
        print(f"Kafka error: {error}")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
