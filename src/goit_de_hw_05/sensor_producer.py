"""Step 2: sensor simulator.

One run = one sensor. Start it several times to simulate several sensors.

Run: python -m goit_de_hw_05.sensor_producer   (stop with Ctrl+C)
"""
import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

from goit_de_hw_05 import config


def make_reading(sensor_id: int) -> dict:
    """Build one reading stamped with the current UTC time."""
    return {
        "sensor_id": sensor_id,
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "temperature": round(random.uniform(*config.TEMPERATURE_RANGE), 1),
        "humidity": round(random.uniform(*config.HUMIDITY_RANGE), 1),
    }


def main() -> None:
    # Sensor ID is random but stays the same for the whole run
    sensor_id = random.randint(1000, 9999)

    producer = KafkaProducer(
        **config.kafka_config(),
        key_serializer=lambda key: str(key).encode(),  # message key = sensor ID
        value_serializer=lambda value: json.dumps(value).encode(),
    )
    print(f"Датчик {sensor_id} запущено / Sensor {sensor_id} started -> {config.TOPIC_SENSORS}")

    try:
        while True:
            reading = make_reading(sensor_id)
            producer.send(config.TOPIC_SENSORS, key=sensor_id, value=reading)
            print(f"Надіслано / Sent: {reading}")
            time.sleep(config.SEND_INTERVAL_SEC)
    except KeyboardInterrupt:
        print("Зупинено / Stopped")
    finally:
        producer.flush()  # wait until all buffered messages are sent
        producer.close()


if __name__ == "__main__":
    main()
