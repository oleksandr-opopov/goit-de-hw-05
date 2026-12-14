"""Reads building_sensors, sends threshold breaches to the alert topics."""
import json

from kafka import KafkaConsumer, KafkaProducer

from config import kafka_config, MY_NAME, SENSORS_TOPIC, TEMP_ALERTS_TOPIC, HUMIDITY_ALERTS_TOPIC

TEMP_MAX = 40
HUMIDITY_MIN, HUMIDITY_MAX = 20, 80


def build_alerts(data):
    """Return [(topic, alert), ...] for one sensor reading."""
    base = {k: data[k] for k in ("sensor_id", "timestamp", "temperature", "humidity")}
    alerts = []
    if data["temperature"] > TEMP_MAX:
        alerts.append((TEMP_ALERTS_TOPIC, base | {
            "message": f"Temperature {data['temperature']}°C exceeds {TEMP_MAX}°C"}))
    h = data["humidity"]
    if h > HUMIDITY_MAX or h < HUMIDITY_MIN:
        alerts.append((HUMIDITY_ALERTS_TOPIC, base | {
            "message": f"Humidity {h}% is outside {HUMIDITY_MIN}-{HUMIDITY_MAX}%"}))
    return alerts


def main():
    consumer = KafkaConsumer(
        SENSORS_TOPIC,
        **kafka_config,
        value_deserializer=lambda v: json.loads(v.decode()),
        auto_offset_reset="earliest",
        group_id=f"{MY_NAME}_alert_processor",
    )
    producer = KafkaProducer(**kafka_config, value_serializer=lambda v: json.dumps(v).encode())
    print(f"Processing {SENSORS_TOPIC} ...")
    try:
        for msg in consumer:
            data = msg.value
            alerts = build_alerts(data)
            print(f"Received: {data} -> {'ALERT' if alerts else 'ok'}")
            for topic, alert in alerts:
                producer.send(topic, key=str(data["sensor_id"]).encode(), value=alert)
                print(f"  sent to {topic}: {alert['message']}")
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        consumer.close()


if __name__ == "__main__":
    main()
