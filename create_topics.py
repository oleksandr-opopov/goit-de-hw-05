from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from config import kafka_config, MY_NAME, SENSORS_TOPIC, TEMP_ALERTS_TOPIC, HUMIDITY_ALERTS_TOPIC

admin_client = KafkaAdminClient(**kafka_config)

for name in (SENSORS_TOPIC, TEMP_ALERTS_TOPIC, HUMIDITY_ALERTS_TOPIC):
    try:
        admin_client.create_topics([NewTopic(name=name, num_partitions=2, replication_factor=1)])
        print(f"Topic '{name}' created")
    except TopicAlreadyExistsError:
        print(f"Topic '{name}' already exists")

print("\nMy topics:")
[print(topic) for topic in admin_client.list_topics() if MY_NAME in topic]

admin_client.close()
