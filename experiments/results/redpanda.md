## redpanda (rpk version: v26.3.2)

```
Topic 'smoke_building_sensors' created
Topic 'smoke_temperature_alerts' created
Topic 'smoke_humidity_alerts' created

My topics:
smoke_building_sensors
smoke_temperature_alerts
smoke_humidity_alerts
readings=20 sensors=[4875, 8521] temperature_alerts=4 humidity_alerts=3 printed=7
  PASS  two sensors wrote readings
  PASS  temperature_alerts == readings with t > 40
  PASS  humidity_alerts == readings with h > 80 or < 20
  PASS  every alert has a message
  PASS  alerts_consumer printed every alert
  PASS  no tracebacks
```

### redpanda: 50,000 readings per run

| format | compression | produce msg/s | consume msg/s | on-disk bytes/msg | round-trip |
|---|---|--:|--:|--:|---|
| json | none | 40,458 | 43,908 | 110.0 | ok |
| json | gzip | 49,840 | 83,714 | 14.7 | ok |
| json | lz4 | 64,038 | 78,346 | 24.1 | ok |
| json | zstd | 67,609 | 85,279 | 15.7 | ok |
| csv | none | 63,321 | 70,999 | 48.1 | ok |
| csv | gzip | 60,509 | 99,023 | 13.2 | ok |
| csv | lz4 | 77,483 | 90,519 | 20.4 | ok |
| csv | zstd | 80,312 | 97,044 | 14.7 | ok |
| msgpack | none | 42,062 | 55,012 | 99.0 | ok |
| msgpack | gzip | 50,035 | 96,062 | 13.8 | ok |
| msgpack | lz4 | 66,707 | 63,164 | 24.3 | ok |
| msgpack | zstd | 73,021 | 95,276 | 15.0 | ok |
| avro | none | 76,857 | 70,093 | 23.2 | ok |
| avro | gzip | 59,868 | 75,734 | 12.2 | ok |
| avro | lz4 | 80,013 | 72,395 | 17.9 | ok |
| avro | zstd | 84,694 | 75,892 | 13.2 | ok |
| struct | none | 76,491 | 80,835 | 24.0 | ok |
| struct | gzip | 35,495 | 88,388 | 11.9 | ok |
| struct | lz4 | 82,344 | 86,228 | 16.2 | ok |
| struct | zstd | 85,383 | 89,626 | 11.8 | ok |
