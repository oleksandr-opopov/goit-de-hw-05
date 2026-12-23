"""Ways to put one sensor reading on the wire: 2 text formats, 3 binary ones.

A reading is the same dict the homework producer sends:
    {"sensor_id": 5847, "timestamp": "2026-12-14T21:22:44+00:00",
     "temperature": 27.9, "humidity": 60.3}
Every codec must decode back to exactly that dict (checked in __main__).
"""
import io
import json
import struct
from datetime import datetime, timezone

import fastavro
import msgpack


def _epoch(iso):
    return int(datetime.fromisoformat(iso).timestamp())


def _iso(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="seconds")


# --- text -------------------------------------------------------------------

def json_enc(r):
    return json.dumps(r).encode()


def json_dec(b):
    return json.loads(b)


def csv_enc(r):  # positional text, no field names
    return f"{r['sensor_id']},{r['timestamp']},{r['temperature']},{r['humidity']}".encode()


def csv_dec(b):
    sid, ts, t, h = b.decode().split(",")
    return {"sensor_id": int(sid), "timestamp": ts, "temperature": float(t), "humidity": float(h)}


# --- binary -----------------------------------------------------------------

def msgpack_enc(r):  # binary JSON: keys still travel with every message
    return msgpack.packb(r)


def msgpack_dec(b):
    return msgpack.unpackb(b)


# Fixed 16-byte layout: uint32 id, int64 epoch seconds, int16 tenths of °C, uint16 tenths of %.
# ponytail: tenths-as-int keeps 1 decimal exactly; float32 would turn 27.9 into 27.899999.
_ST = struct.Struct("!IqhH")


def struct_enc(r):
    return _ST.pack(r["sensor_id"], _epoch(r["timestamp"]),
                    round(r["temperature"] * 10), round(r["humidity"] * 10))


def struct_dec(b):
    sid, ts, t, h = _ST.unpack(b)
    return {"sensor_id": sid, "timestamp": _iso(ts), "temperature": t / 10, "humidity": h / 10}


# Avro: schema lives outside the message (in a schema registry in real setups).
_AVRO = fastavro.parse_schema({
    "type": "record", "name": "Reading", "fields": [
        {"name": "sensor_id", "type": "int"},
        {"name": "timestamp", "type": "long"},
        {"name": "temperature", "type": "float"},
        {"name": "humidity", "type": "float"},
    ]})


def avro_enc(r):
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, _AVRO, r | {"timestamp": _epoch(r["timestamp"])})
    return buf.getvalue()


def avro_dec(b):
    r = fastavro.schemaless_reader(io.BytesIO(b), _AVRO)
    return r | {"timestamp": _iso(r["timestamp"]),
                "temperature": round(r["temperature"], 1), "humidity": round(r["humidity"], 1)}


CODECS = {  # name: (kind, encode, decode)
    "json": ("text", json_enc, json_dec),
    "csv": ("text", csv_enc, csv_dec),
    "msgpack": ("binary", msgpack_enc, msgpack_dec),
    "avro": ("binary", avro_enc, avro_dec),
    "struct": ("binary", struct_enc, struct_dec),
}


def sample(n, seed=42):
    import random
    rnd = random.Random(seed)
    t0 = 1797283364  # fixed start so runs are comparable
    return [{"sensor_id": rnd.randint(1000, 9999),
             "timestamp": _iso(t0 + i * 2),
             "temperature": round(rnd.uniform(25, 45), 1),
             "humidity": round(rnd.uniform(15, 85), 1)} for i in range(n)]


if __name__ == "__main__":
    recs = sample(20_000)
    for name, (_, enc, dec) in CODECS.items():
        assert all(dec(enc(r)) == r for r in recs), name
    print("all codecs round-trip exactly")
