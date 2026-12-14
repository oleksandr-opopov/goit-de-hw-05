## kafka-3.9 (3.9.0)

```
Topic 'smoke_building_sensors' created
Topic 'smoke_temperature_alerts' created
Topic 'smoke_humidity_alerts' created

My topics:
smoke_humidity_alerts
smoke_building_sensors
smoke_temperature_alerts
readings=20 sensors=[4870, 5650] temperature_alerts=5 humidity_alerts=1 printed=6
  PASS  two sensors wrote readings
  PASS  temperature_alerts == readings with t > 40
  PASS  humidity_alerts == readings with h > 80 or < 20
  PASS  every alert has a message
  PASS  alerts_consumer printed every alert
  PASS  no tracebacks
```

### kafka-3.9: 50,000 readings per run

| format | compression | produce msg/s | consume msg/s | on-disk bytes/msg | round-trip |
|---|---|--:|--:|--:|---|
| json | none | 39,383 | 43,790 | 110.0 | ok |
| json | gzip | 50,301 | 85,316 | 14.7 | ok |
| json | lz4 | 62,366 | 77,684 | 24.1 | ok |
| json | zstd | 70,030 | 85,845 | 15.7 | ok |
| csv | none | 62,998 | 70,457 | 48.1 | ok |
| csv | gzip | 60,245 | 98,355 | 13.2 | ok |
| csv | lz4 | 76,903 | 91,803 | 20.4 | ok |
| csv | zstd | 80,731 | 95,437 | 14.7 | ok |
| msgpack | none | 42,188 | 53,901 | 99.0 | ok |
| msgpack | gzip | 49,841 | 96,706 | 13.7 | ok |
| msgpack | lz4 | 64,470 | 86,543 | 24.3 | ok |
| msgpack | zstd | 69,164 | 93,185 | 15.0 | ok |
| avro | none | 77,640 | 81,511 | 23.2 | ok |
| avro | gzip | 59,961 | 73,861 | 12.2 | ok |
| avro | lz4 | 81,337 | 72,668 | 17.8 | ok |
| avro | zstd | 83,924 | 75,450 | 13.2 | ok |
| struct | none | 76,857 | 96,842 | 24.0 | ok |
| struct | gzip | 35,244 | 87,715 | 11.9 | ok |
| struct | lz4 | 82,032 | 87,863 | 16.2 | ok |
| struct | zstd | 84,912 | 90,512 | 11.8 | ok |
