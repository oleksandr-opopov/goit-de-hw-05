"""Alert rule checks that do not need Kafka.

Run: python -m unittest -v
"""
import unittest

from goit_de_hw_05 import alert_processor as processor_module
from goit_de_hw_05 import config

check_reading = processor_module.check_reading


def reading(temperature: float, humidity: float) -> dict:
    return {"sensor_id": 1, "timestamp": "2026-01-01T00:00:00+00:00",
            "temperature": temperature, "humidity": humidity}


class CheckReadingTest(unittest.TestCase):
    def test_normal_values_give_no_alerts(self):
        self.assertEqual(check_reading(reading(30, 50)), [])

    def test_boundaries_are_not_alerts(self):
        self.assertEqual(check_reading(reading(40.0, 80.0)), [])
        self.assertEqual(check_reading(reading(30.0, 20.0)), [])

    def test_temperature_above_40_goes_to_temperature_alerts(self):
        topics = [topic for topic, _ in check_reading(reading(40.1, 50))]
        self.assertEqual(topics, [config.TOPIC_TEMPERATURE_ALERTS])

    def test_humidity_above_80_goes_to_humidity_alerts(self):
        topics = [topic for topic, _ in check_reading(reading(30, 80.1))]
        self.assertEqual(topics, [config.TOPIC_HUMIDITY_ALERTS])

    def test_humidity_below_20_goes_to_humidity_alerts(self):
        topics = [topic for topic, _ in check_reading(reading(30, 19.9))]
        self.assertEqual(topics, [config.TOPIC_HUMIDITY_ALERTS])

    def test_both_thresholds_give_two_alerts(self):
        topics = [topic for topic, _ in check_reading(reading(44, 84))]
        self.assertEqual(topics, [config.TOPIC_TEMPERATURE_ALERTS, config.TOPIC_HUMIDITY_ALERTS])

    def test_alert_has_sensor_values_time_and_message(self):
        _, alert = check_reading(reading(41, 50))[0]
        for key in ("sensor_id", "timestamp", "temperature", "humidity", "message"):
            self.assertIn(key, alert)
        self.assertEqual(alert["temperature"], 41)
        self.assertIn("40", alert["message"])


if __name__ == "__main__":
    unittest.main()
