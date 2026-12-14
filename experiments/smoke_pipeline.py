"""Runs the real homework scripts against a broker and checks the result.

Starts create_topics, alert_processor, alerts_consumer and two sensor_producers
as separate processes, lets them work, then reads all three topics back and
checks that the alert topics hold exactly the readings that break a threshold.

    KAFKA_BOOTSTRAP=localhost:9092 python smoke_pipeline.py
"""
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from kafka import KafkaConsumer

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable
BOOT = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
NAME = "smoke"
env = os.environ | {"KAFKA_BOOTSTRAP": BOOT, "MY_NAME": NAME, "PYTHONUNBUFFERED": "1"}


def start(script):
    # Restore default SIGINT: shells start background jobs with it ignored, and then
    # Python would not raise KeyboardInterrupt, so the scripts could not shut down cleanly.
    return subprocess.Popen([PY, script], cwd=ROOT, env=env, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL))


def read_all(topic):
    c = KafkaConsumer(topic, bootstrap_servers=BOOT, auto_offset_reset="earliest",
                      enable_auto_commit=False, consumer_timeout_ms=5000)
    out = [json.loads(m.value) for m in c]
    c.close()
    return out


subprocess.run([PY, "create_topics.py"], cwd=ROOT, env=env, check=True)
workers = [start("alert_processor.py"), start("alerts_consumer.py")]
time.sleep(3)
sensors = [start("sensor_producer.py"), start("sensor_producer.py")]
time.sleep(20)
for p in sensors:
    p.send_signal(signal.SIGINT)  # producer flushes on Ctrl+C
time.sleep(4)
for p in workers:
    p.send_signal(signal.SIGINT)
logs = [p.communicate(timeout=15)[0] for p in sensors + workers]

readings = read_all(f"{NAME}_building_sensors")
temp = read_all(f"{NAME}_temperature_alerts")
hum = read_all(f"{NAME}_humidity_alerts")

key = lambda r: (r["sensor_id"], r["timestamp"])
want_temp = {key(r) for r in readings if r["temperature"] > 40}
want_hum = {key(r) for r in readings if r["humidity"] > 80 or r["humidity"] < 20}
sensor_ids = {r["sensor_id"] for r in readings}
consumer_lines = logs[-1].count(" :: ")

checks = {
    "two sensors wrote readings": len(sensor_ids) == 2,
    "temperature_alerts == readings with t > 40": {key(a) for a in temp} == want_temp,
    "humidity_alerts == readings with h > 80 or < 20": {key(a) for a in hum} == want_hum,
    "every alert has a message": all(a.get("message") for a in temp + hum),
    "alerts_consumer printed every alert": consumer_lines == len(temp) + len(hum),
    "no tracebacks": not any("Traceback" in log for log in logs),
}
print(f"readings={len(readings)} sensors={sorted(sensor_ids)} "
      f"temperature_alerts={len(temp)} humidity_alerts={len(hum)} printed={consumer_lines}")
for name, ok in checks.items():
    print(f"  {'PASS' if ok else 'FAIL'}  {name}")
if not all(checks.values()):
    print("\n".join(logs))
    sys.exit(1)
