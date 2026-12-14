from alert_processor import build_alerts, TEMP_ALERTS_TOPIC, HUMIDITY_ALERTS_TOPIC


def r(t, h):
    return {"sensor_id": 1, "timestamp": "x", "temperature": t, "humidity": h}


assert build_alerts(r(30, 50)) == []
assert build_alerts(r(40, 80)) == []  # boundaries are not breaches
assert build_alerts(r(20, 20)) == []
assert [t for t, _ in build_alerts(r(40.1, 50))] == [TEMP_ALERTS_TOPIC]
assert [t for t, _ in build_alerts(r(30, 19.9))] == [HUMIDITY_ALERTS_TOPIC]
assert [t for t, _ in build_alerts(r(44, 84))] == [TEMP_ALERTS_TOPIC, HUMIDITY_ALERTS_TOPIC]
print("ok")
