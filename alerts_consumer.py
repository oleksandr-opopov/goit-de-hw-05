"""Reads temperature_alerts and humidity_alerts and prints them."""
import json

from kafka import KafkaConsumer

from config import kafka_config, MY_NAME, TEMP_ALERTS_TOPIC, HUMIDITY_ALERTS_TOPIC

consumer = KafkaConsumer(
    TEMP_ALERTS_TOPIC,
    HUMIDITY_ALERTS_TOPIC,
    **kafka_config,
    value_deserializer=lambda v: json.loads(v.decode()),
    auto_offset_reset="earliest",
    group_id=f"{MY_NAME}_alerts_consumer",
)
print(f"Listening on {TEMP_ALERTS_TOPIC}, {HUMIDITY_ALERTS_TOPIC} ...")

try:
    for msg in consumer:
        a = msg.value
        print(f"[{msg.topic}] sensor={a['sensor_id']} time={a['timestamp']} "
              f"t={a['temperature']}°C h={a['humidity']}% :: {a['message']}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
