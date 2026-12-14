100,000 readings, Python, one core

| format | kind | bytes/msg | encode µs/msg | decode µs/msg | gzip bytes/msg | lz4 bytes/msg | zstd bytes/msg |
|---|---|--:|--:|--:|--:|--:|--:|
| json | text | 100.0 | 1.78 | 1.51 | 11.2 | 19.7 | 11.6 |
| csv | text | 40.0 | 0.63 | 0.60 | 9.8 | 16.4 | 9.9 |
| msgpack | binary | 89.0 | 0.53 | 0.54 | 11.1 | 20.3 | 11.5 |
| avro | binary | 15.2 | 2.26 | 3.21 | 9.0 | 12.7 | 9.2 |
| struct | binary | 16.0 | 0.58 | 1.42 | 8.6 | 11.6 | 8.0 |
