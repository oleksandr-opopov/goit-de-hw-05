import os
import warnings

# kafka-python 2.3 warns about plain-lambda (de)serializers; noise in screenshots.
warnings.filterwarnings("ignore", category=DeprecationWarning)

# Local docker-compose broker by default. For the course's remote broker set
# KAFKA_BOOTSTRAP, KAFKA_USER, KAFKA_PASSWORD (SASL_PLAINTEXT / PLAIN).
kafka_config: dict = {"bootstrap_servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")}
if os.getenv("KAFKA_USER"):
    kafka_config |= {
        "security_protocol": "SASL_PLAINTEXT",
        "sasl_mechanism": "PLAIN",
        "sasl_plain_username": os.environ["KAFKA_USER"],
        "sasl_plain_password": os.environ["KAFKA_PASSWORD"],
    }

MY_NAME = os.getenv("MY_NAME", "oleksandr_popov")
SENSORS_TOPIC = f"{MY_NAME}_building_sensors"
TEMP_ALERTS_TOPIC = f"{MY_NAME}_temperature_alerts"
HUMIDITY_ALERTS_TOPIC = f"{MY_NAME}_humidity_alerts"
