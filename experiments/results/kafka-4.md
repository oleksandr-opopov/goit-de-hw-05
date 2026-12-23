## kafka-4 (4.3.1)

```
Topic 'smoke_building_sensors' created
Topic 'smoke_temperature_alerts' created
Topic 'smoke_humidity_alerts' created

My topics:
smoke_humidity_alerts
smoke_building_sensors
smoke_temperature_alerts
readings=20 sensors=[3777, 6267] temperature_alerts=5 humidity_alerts=3 printed=8
  PASS  two sensors wrote readings
  PASS  temperature_alerts == readings with t > 40
  PASS  humidity_alerts == readings with h > 80 or < 20
  PASS  every alert has a message
  PASS  alerts_consumer printed every alert
  PASS  no tracebacks
```

### kafka-4: 50,000 readings per run

| format | compression | produce msg/s | consume msg/s | on-disk bytes/msg | round-trip |
|---|---|--:|--:|--:|---|
| json | none | 39,641 | 43,660 | 110.0 | ok |
| json | gzip | 49,326 | 103,073 | 14.7 | ok |
| json | lz4 | 63,090 | 78,616 | 24.1 | ok |
| json | zstd | 67,398 | 85,440 | 15.7 | ok |
| csv | none | 63,178 | 69,833 | 48.0 | ok |
| csv | gzip | 61,531 | 99,577 | 13.2 | ok |
| csv | lz4 | 78,475 | 111,811 | 20.3 | ok |
| csv | zstd | 82,041 | 98,438 | 14.7 | ok |
| msgpack | none | 42,163 | 49,102 | 99.0 | ok |
| msgpack | gzip | 48,559 | 95,807 | 13.8 | ok |
| msgpack | lz4 | 65,625 | 84,664 | 24.3 | ok |
| msgpack | zstd | 68,685 | 118,806 | 15.0 | ok |
| avro | none | 78,321 | 69,983 | 23.2 | ok |
| avro | gzip | 60,332 | 75,337 | 12.2 | ok |
| avro | lz4 | 81,761 | 73,435 | 17.8 | ok |
| avro | zstd | 84,574 | 75,612 | 13.1 | ok |
| struct | none | 76,814 | 80,472 | 24.0 | ok |
| struct | gzip | 35,749 | 110,975 | 11.9 | ok |
| struct | lz4 | 82,463 | 87,493 | 16.2 | ok |
| struct | zstd | 85,224 | 90,409 | 11.8 | ok |
