"""Connection settings and topic names.

Secrets are read only from environment variables; none are stored in code.
"""
import os

# Prefix for topic and consumer group names, unique per student
PREFIX = os.getenv("TOPIC_PREFIX", "oleksandr_popov")


def kafka_config() -> dict:
    """Keyword arguments for KafkaAdminClient, KafkaProducer and KafkaConsumer.

    Local: set nothing, the default is PLAINTEXT on localhost:9092.
    Course broker: set KAFKA_BOOTSTRAP_SERVERS, KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT,
    KAFKA_USERNAME and KAFKA_PASSWORD.
    """
    protocol = os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    config = {
        "bootstrap_servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(","),
        "security_protocol": protocol,
    }
    if protocol.startswith("SASL"):
        config.update(
            sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
            sasl_plain_username=os.environ["KAFKA_USERNAME"],
            sasl_plain_password=os.environ["KAFKA_PASSWORD"],
        )
    return config


# Topics from the assignment
TOPIC_SENSORS = f"{PREFIX}_building_sensors"
TOPIC_TEMPERATURE_ALERTS = f"{PREFIX}_temperature_alerts"
TOPIC_HUMIDITY_ALERTS = f"{PREFIX}_humidity_alerts"

# Separate consumer groups so the processor and the reader do not interfere
GROUP_ALERT_PROCESSOR = f"{PREFIX}_alert_processor"
GROUP_ALERTS_READER = f"{PREFIX}_alerts_reader"

# Sensor value ranges used by the simulator
TEMPERATURE_RANGE = (25.0, 45.0)
HUMIDITY_RANGE = (15.0, 85.0)

# Alert thresholds
TEMPERATURE_MAX = 40.0  # alert if temperature > 40
HUMIDITY_MAX = 80.0     # alert if humidity > 80
HUMIDITY_MIN = 20.0     # alert if humidity < 20

# Pause between readings, in seconds
SEND_INTERVAL_SEC = 2
