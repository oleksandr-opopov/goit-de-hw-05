"""Tests for 4_alerts_reader.py: how an alert line is formatted, no broker needed.

Run: python -m unittest -v
"""
import unittest

from goit_de_hw_05 import alerts_reader as reader_module

from goit_de_hw_05 import config



class FormatAlertTest(unittest.TestCase):
    def setUp(self):
        self.alert = {
            "sensor_id": 4242,
            "timestamp": "2026-01-01T12:00:00+00:00",
            "temperature": 41.5,
            "humidity": 50.0,
            "message": "Температура 41.5 °C перевищує 40.0 °C",
        }

    def test_line_contains_topic_sensor_time_values_and_message(self):
        line = reader_module.format_alert(config.TOPIC_TEMPERATURE_ALERTS, self.alert)
        self.assertIn(f"[{config.TOPIC_TEMPERATURE_ALERTS}]", line)
        self.assertIn("sensor=4242", line)
        self.assertIn("time=2026-01-01T12:00:00+00:00", line)
        self.assertIn("temperature=41.5", line)
        self.assertIn("humidity=50.0", line)
        self.assertIn(self.alert["message"], line)

    def test_line_is_single_line(self):
        line = reader_module.format_alert(config.TOPIC_HUMIDITY_ALERTS, self.alert)
        self.assertNotIn("\n", line)


if __name__ == "__main__":
    unittest.main()
