"""Tests for 1_create_topics.py: the list of topics to create, no broker needed.

Run: python -m unittest -v
"""
import unittest

from goit_de_hw_05 import create_topics as topics_module

from goit_de_hw_05 import config



class TopicListTest(unittest.TestCase):
    def test_three_topics_from_assignment(self):
        self.assertEqual(len(topics_module.TOPICS), 3)

    def test_topics_are_the_sensor_and_two_alert_topics(self):
        self.assertEqual(topics_module.TOPICS, [
            config.TOPIC_SENSORS,
            config.TOPIC_TEMPERATURE_ALERTS,
            config.TOPIC_HUMIDITY_ALERTS,
        ])

    def test_topic_names_are_unique(self):
        self.assertEqual(len(set(topics_module.TOPICS)), 3)


if __name__ == "__main__":
    unittest.main()
