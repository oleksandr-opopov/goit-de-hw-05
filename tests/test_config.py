"""Tests for config.py: topic names, thresholds and Kafka connection settings.

Run: python -m unittest -v
"""
import unittest
from unittest import mock

from goit_de_hw_05 import config


class TopicNamesTest(unittest.TestCase):
    def test_topic_names_use_prefix(self):
        self.assertEqual(config.TOPIC_SENSORS, f"{config.PREFIX}_building_sensors")
        self.assertEqual(config.TOPIC_TEMPERATURE_ALERTS, f"{config.PREFIX}_temperature_alerts")
        self.assertEqual(config.TOPIC_HUMIDITY_ALERTS, f"{config.PREFIX}_humidity_alerts")

    def test_consumer_groups_are_different(self):
        self.assertNotEqual(config.GROUP_ALERT_PROCESSOR, config.GROUP_ALERTS_READER)


class ThresholdsTest(unittest.TestCase):
    def test_assignment_thresholds(self):
        self.assertEqual(config.TEMPERATURE_MAX, 40.0)
        self.assertEqual(config.HUMIDITY_MAX, 80.0)
        self.assertEqual(config.HUMIDITY_MIN, 20.0)

    def test_assignment_generation_ranges(self):
        self.assertEqual(config.TEMPERATURE_RANGE, (25.0, 45.0))
        self.assertEqual(config.HUMIDITY_RANGE, (15.0, 85.0))


class KafkaConfigTest(unittest.TestCase):
    def test_local_defaults_are_plaintext_localhost(self):
        with mock.patch.dict("os.environ", {}, clear=True):
            cfg = config.kafka_config()
        self.assertEqual(cfg, {"bootstrap_servers": ["localhost:9092"],
                               "security_protocol": "PLAINTEXT"})

    def test_bootstrap_servers_are_split_by_comma(self):
        env = {"KAFKA_BOOTSTRAP_SERVERS": "a:9092,b:9092"}
        with mock.patch.dict("os.environ", env, clear=True):
            cfg = config.kafka_config()
        self.assertEqual(cfg["bootstrap_servers"], ["a:9092", "b:9092"])

    def test_sasl_adds_credentials_from_environment(self):
        env = {"KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT",
               "KAFKA_USERNAME": "user", "KAFKA_PASSWORD": "secret"}
        with mock.patch.dict("os.environ", env, clear=True):
            cfg = config.kafka_config()
        self.assertEqual(cfg["security_protocol"], "SASL_PLAINTEXT")
        self.assertEqual(cfg["sasl_mechanism"], "PLAIN")
        self.assertEqual(cfg["sasl_plain_username"], "user")
        self.assertEqual(cfg["sasl_plain_password"], "secret")

    def test_sasl_without_password_fails_loudly(self):
        env = {"KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT", "KAFKA_USERNAME": "user"}
        with mock.patch.dict("os.environ", env, clear=True):
            with self.assertRaises(KeyError):
                config.kafka_config()


if __name__ == "__main__":
    unittest.main()
