"""One run = one sensor. Start several times to simulate several sensors."""
import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

from config import kafka_config, SENSORS_TOPIC

sensor_id = random.randint(1000, 9999)  # constant for this run
producer = KafkaProducer(
    **kafka_config,
    value_serializer=lambda v: json.dumps(v).encode(),
    key_serializer=lambda k: str(k).encode(),
)
print(f"Sensor {sensor_id} started -> {SENSORS_TOPIC}")

try:
    while True:
        data = {
            "sensor_id": sensor_id,
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "temperature": round(random.uniform(25, 45), 1),
            "humidity": round(random.uniform(15, 85), 1),
        }
        producer.send(SENSORS_TOPIC, key=sensor_id, value=data)
        print(f"Sent: {data}")
        time.sleep(2)
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    producer.close()
