"""Step 1: create the three topics.

Run: python -m goit_de_hw_05.create_topics
"""
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from goit_de_hw_05 import config

TOPICS = [config.TOPIC_SENSORS, config.TOPIC_TEMPERATURE_ALERTS, config.TOPIC_HUMIDITY_ALERTS]


def main() -> None:
    admin_client = KafkaAdminClient(**config.kafka_config())
    try:
        for name in TOPICS:
            try:
                admin_client.create_topics([NewTopic(name=name, num_partitions=1, replication_factor=1)])
                print(f"Топік створено / Topic created: {name}")
            except TopicAlreadyExistsError:
                print(f"Топік уже існує / Topic already exists: {name}")

        # Command from the assignment: list the topics that belong to this student
        [print(topic) for topic in admin_client.list_topics() if config.PREFIX in topic]
    finally:
        admin_client.close()


if __name__ == "__main__":
    main()
