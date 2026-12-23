"""Step 4: read alerts from both alert topics and print them.

Run: python -m goit_de_hw_05.alerts_reader   (stop with Ctrl+C)
"""
import json

from kafka import KafkaConsumer

from goit_de_hw_05 import config


def format_alert(topic: str, alert: dict) -> str:
    """Build one line for the screen."""
    return (f"[{topic}] sensor={alert['sensor_id']} time={alert['timestamp']} "
            f"temperature={alert['temperature']} humidity={alert['humidity']} :: {alert['message']}")


def main() -> None:
    consumer = KafkaConsumer(
        config.TOPIC_TEMPERATURE_ALERTS,
        config.TOPIC_HUMIDITY_ALERTS,
        **config.kafka_config(),
        group_id=config.GROUP_ALERTS_READER,
        auto_offset_reset="earliest",
        value_deserializer=lambda value: json.loads(value.decode()),
    )
    print(f"Очікування тривог / Waiting for alerts: {config.TOPIC_TEMPERATURE_ALERTS}, "
          f"{config.TOPIC_HUMIDITY_ALERTS}")

    try:
        for message in consumer:
            print(format_alert(message.topic, message.value))
    except KeyboardInterrupt:
        print("Зупинено / Stopped")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
