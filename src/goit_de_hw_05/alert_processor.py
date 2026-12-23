"""Step 3: filter readings into alert topics.

Reads building_sensors and sends alerts to temperature_alerts and humidity_alerts.

Run: python -m goit_de_hw_05.alert_processor   (stop with Ctrl+C)
"""
import json

from kafka import KafkaConsumer, KafkaProducer

from goit_de_hw_05 import config


def check_reading(reading: dict) -> list[tuple[str, dict]]:
    """Return (topic, alert) pairs for one reading.

    An empty list means all values are normal. Boundary values are not alerts:
    40.0 °C and 80 % do not trigger one.
    """
    base = {key: reading[key] for key in ("sensor_id", "timestamp", "temperature", "humidity")}
    temperature = reading["temperature"]
    humidity = reading["humidity"]
    alerts = []

    if temperature > config.TEMPERATURE_MAX:
        alerts.append((config.TOPIC_TEMPERATURE_ALERTS, {
            **base,
            "message": f"Температура {temperature} °C перевищує {config.TEMPERATURE_MAX} °C",
        }))

    if humidity > config.HUMIDITY_MAX or humidity < config.HUMIDITY_MIN:
        alerts.append((config.TOPIC_HUMIDITY_ALERTS, {
            **base,
            "message": (f"Вологість {humidity} % виходить за межі "
                        f"{config.HUMIDITY_MIN}–{config.HUMIDITY_MAX} %"),
        }))

    return alerts


def main() -> None:
    consumer = KafkaConsumer(
        config.TOPIC_SENSORS,
        **config.kafka_config(),
        group_id=config.GROUP_ALERT_PROCESSOR,
        auto_offset_reset="earliest",  # a new group starts from the beginning of the topic
        value_deserializer=lambda value: json.loads(value.decode()),
    )
    producer = KafkaProducer(
        **config.kafka_config(),
        key_serializer=lambda key: str(key).encode(),
        # ensure_ascii=False keeps Ukrainian text readable in the topic; the bytes are UTF-8
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode(),
    )
    print(f"Обробка / Processing {config.TOPIC_SENSORS}")

    try:
        for message in consumer:
            reading = message.value
            print(f"Отримано / Received: {reading}")
            for topic, alert in check_reading(reading):
                producer.send(topic, key=alert["sensor_id"], value=alert)
                print(f"  -> {topic}: {alert['message']}")
    except KeyboardInterrupt:
        print("Зупинено / Stopped")
    finally:
        producer.flush()
        producer.close()
        consumer.close()


if __name__ == "__main__":
    main()
