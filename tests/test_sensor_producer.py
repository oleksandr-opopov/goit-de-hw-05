"""Tests for 2_sensor_producer.py: reading generation, no broker needed.

Run: python -m unittest -v
"""
import unittest

from goit_de_hw_05 import sensor_producer as producer_module
from datetime import datetime




class MakeReadingTest(unittest.TestCase):
    def test_reading_has_all_fields(self):
        reading = producer_module.make_reading(4242)
        self.assertEqual(set(reading), {"sensor_id", "timestamp", "temperature", "humidity"})

    def test_sensor_id_is_passed_through(self):
        self.assertEqual(producer_module.make_reading(4242)["sensor_id"], 4242)

    def test_values_stay_inside_assignment_ranges(self):
        for _ in range(500):
            reading = producer_module.make_reading(1)
            self.assertGreaterEqual(reading["temperature"], 25.0)
            self.assertLessEqual(reading["temperature"], 45.0)
            self.assertGreaterEqual(reading["humidity"], 15.0)
            self.assertLessEqual(reading["humidity"], 85.0)

    def test_values_have_one_decimal_place(self):
        for _ in range(100):
            reading = producer_module.make_reading(1)
            self.assertEqual(reading["temperature"], round(reading["temperature"], 1))
            self.assertEqual(reading["humidity"], round(reading["humidity"], 1))

    def test_timestamp_is_utc_iso_string(self):
        reading = producer_module.make_reading(1)
        parsed = datetime.fromisoformat(reading["timestamp"])
        self.assertIsNotNone(parsed.utcoffset())
        self.assertEqual(parsed.utcoffset().total_seconds(), 0)

    def test_readings_are_not_all_identical(self):
        readings = {(r["temperature"], r["humidity"])
                    for r in (producer_module.make_reading(1) for _ in range(20))}
        self.assertGreater(len(readings), 1)


if __name__ == "__main__":
    unittest.main()
