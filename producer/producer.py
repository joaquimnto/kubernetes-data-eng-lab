"""
producer.py
===========
Kafka Producer for the sensor-readings lab.

What this script does:
  - Generates fake sensor readings every 1 second
  - Each message is a JSON object with: timestamp, sensor_id, temperature, humidity
  - Sends messages to the Kafka topic "sensor-readings"

Message format:
  {
    "timestamp": "2024-01-15T10:30:00.123456",
    "sensor_id": "sensor-4",
    "temperature": 23.7,
    "humidity": 61.2
  }

The KAFKA_BOOTSTRAP_SERVERS environment variable controls where to connect.
Default: kafka.lab.svc.cluster.local:9092  (the Kafka service inside the cluster)
"""

import json
import os
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

# ---------------------------------------------------------------------------
# Configuration — read from environment so we can override in tests
# ---------------------------------------------------------------------------
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka.lab.svc.cluster.local:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "sensor-readings")
SEND_INTERVAL_SEC = float(os.getenv("SEND_INTERVAL_SEC", "1"))

SENSOR_IDS = [f"sensor-{i}" for i in range(1, 6)]  # sensor-1 … sensor-5


def delivery_report(err, msg):
    """
    Callback invoked by librdkafka after a message is acknowledged by the broker.
    If err is None, the message was delivered successfully.
    """
    if err is not None:
        print(f"  [ERROR] Delivery failed: {err}")
    else:
        print(f"  [OK] Delivered to {msg.topic()} [{msg.partition()}] offset {msg.offset()}")


def generate_reading() -> dict:
    """Return a single fake sensor reading."""
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "sensor_id": random.choice(SENSOR_IDS),
        "temperature": round(random.uniform(18.0, 35.0), 2),  # Celsius
        "humidity": round(random.uniform(30.0, 90.0), 2),     # Percent
    }


def main():
    print(f"Connecting to Kafka at {BOOTSTRAP_SERVERS}")
    print(f"Publishing to topic: {TOPIC}")
    print(f"Send interval: {SEND_INTERVAL_SEC}s\n")

    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})

    try:
        while True:
            reading = generate_reading()
            payload = json.dumps(reading).encode("utf-8")

            # Produce the message — it is buffered internally by librdkafka
            producer.produce(
                topic=TOPIC,
                value=payload,
                on_delivery=delivery_report,
            )

            # poll() triggers the delivery_report callbacks for buffered messages
            producer.poll(0)

            print(f"Sent: {reading}")
            time.sleep(SEND_INTERVAL_SEC)

    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        # Wait for all buffered messages to be delivered before exiting
        print("Flushing remaining messages...")
        producer.flush()
        print("Done.")


if __name__ == "__main__":
    main()
