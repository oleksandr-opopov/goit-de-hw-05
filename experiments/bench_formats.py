"""Offline benchmark: size and CPU cost of each format, no broker needed.

Compression columns: bytes per message after compressing batches of 500
messages, the way a Kafka producer compresses a whole record batch.
"""
import gzip
import time

import lz4.frame
import zstandard

from formats import CODECS, sample

N, BATCH = 100_000, 500
recs = sample(N)
zstd = zstandard.ZstdCompressor()
COMPRESS = {"gzip": gzip.compress, "lz4": lz4.frame.compress, "zstd": zstd.compress}

print(f"{N:,} readings, Python, one core\n")
print("| format | kind | bytes/msg | encode µs/msg | decode µs/msg | "
      + " | ".join(f"{c} bytes/msg" for c in COMPRESS) + " |")
print("|---|---|--:|--:|--:|" + "--:|" * len(COMPRESS))
for name, (kind, enc, dec) in CODECS.items():
    t = time.perf_counter(); blobs = [enc(r) for r in recs]; t_enc = time.perf_counter() - t
    t = time.perf_counter(); out = [dec(b) for b in blobs]; t_dec = time.perf_counter() - t
    assert out == recs
    size = sum(map(len, blobs)) / N
    comp = []
    for f in COMPRESS.values():
        total = sum(len(f(b"".join(blobs[i:i + BATCH]))) for i in range(0, N, BATCH))
        comp.append(f"{total / N:.1f}")
    print(f"| {name} | {kind} | {size:.1f} | {t_enc / N * 1e6:.2f} | {t_dec / N * 1e6:.2f} | "
          + " | ".join(comp) + " |")
