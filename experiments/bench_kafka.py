"""End-to-end benchmark against a live broker (Kafka or Redpanda).

For every format x compression: produce N readings, read them back, check every
decoded reading equals the original, and ask the broker how many bytes the
topic takes on disk.

    KAFKA_BOOTSTRAP=localhost:9092 python bench_kafka.py <label>
"""
import os
import sys
import time

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

from formats import CODECS, sample

BOOT = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
LABEL = sys.argv[1] if len(sys.argv) > 1 else BOOT
N = int(os.getenv("BENCH_N", "50000"))
COMPRESSIONS = [None, "gzip", "lz4", "zstd"]

recs = sample(N)
admin = KafkaAdminClient(bootstrap_servers=BOOT)


def disk_bytes(topic):
    """Topic size on the broker, from DescribeLogDirs."""
    total = 0
    for broker in admin.describe_log_dirs():
        for log_dir in broker["log_dirs"]:
            for t in log_dir["topics"]:
                if t["name"] == topic:
                    total += sum(p["partition_size"] for p in t["partitions"])
    return total


def run(fmt, comp):
    _, enc, dec = CODECS[fmt]
    topic = f"bench_{fmt}_{comp or 'none'}"
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    blobs = [enc(r) for r in recs]  # encode cost is measured offline; here only I/O

    producer = KafkaProducer(bootstrap_servers=BOOT, compression_type=comp,
                             linger_ms=5, batch_size=256 * 1024)
    t = time.perf_counter()
    for b in blobs:
        producer.send(topic, b)
    producer.flush()
    t_prod = time.perf_counter() - t
    producer.close()

    consumer = KafkaConsumer(topic, bootstrap_servers=BOOT, auto_offset_reset="earliest",
                             enable_auto_commit=False, consumer_timeout_ms=10_000)
    t = time.perf_counter()
    got = []
    for msg in consumer:
        got.append(dec(msg.value))
        if len(got) == N:
            break
    t_cons = time.perf_counter() - t
    consumer.close()

    ok = got == recs  # 1 partition keeps order, so lists must match exactly
    time.sleep(1)  # let the broker roll its size stats
    return t_prod, t_cons, disk_bytes(topic), ok


print(f"\n### {LABEL}: {N:,} readings per run\n")
print("| format | compression | produce msg/s | consume msg/s | on-disk bytes/msg | round-trip |")
print("|---|---|--:|--:|--:|---|")
failed = False
for fmt in CODECS:
    for comp in COMPRESSIONS:
        tp, tc, size, ok = run(fmt, comp)
        failed |= not ok
        print(f"| {fmt} | {comp or 'none'} | {N / tp:,.0f} | {N / tc:,.0f} | {size / N:.1f} | "
              f"{'ok' if ok else 'MISMATCH'} |", flush=True)
admin.close()
sys.exit(1 if failed else 0)
