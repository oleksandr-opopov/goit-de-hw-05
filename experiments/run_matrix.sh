#!/usr/bin/env bash
# Starts each broker in turn on localhost:9092, runs the pipeline smoke test and
# the broker benchmark against it, then removes it. Works with docker or podman.
#   ./run_matrix.sh                 # all brokers
#   ./run_matrix.sh redpanda        # just one
set -uo pipefail
cd "$(dirname "$0")"
PY=../.venv/bin/python
DOCKER=${DOCKER:-docker}
OUT=results; mkdir -p "$OUT"

start_broker() {
  case $1 in
    kafka-3.9) $DOCKER run -d --name hw05-bench -p 9092:9092 apache/kafka:3.9.0 ;;
    kafka-4)   $DOCKER run -d --name hw05-bench -p 9092:9092 apache/kafka:latest ;;
    redpanda)  $DOCKER run -d --name hw05-bench -p 9092:9092 docker.io/redpandadata/redpanda:latest \
                 redpanda start --mode dev-container --smp 1 \
                 --kafka-addr 0.0.0.0:9092 --advertise-kafka-addr localhost:9092 ;;
  esac >/dev/null
}

version() {
  case $1 in
    kafka-*)  $DOCKER exec hw05-bench /opt/kafka/bin/kafka-topics.sh --version ;;
    redpanda) $DOCKER exec hw05-bench rpk version | head -1 ;;
  esac
}

wait_ready() {
  for _ in $(seq 1 60); do
    $PY -c "from kafka.admin import KafkaAdminClient as A; A(bootstrap_servers='localhost:9092').list_topics()" \
      >/dev/null 2>&1 && return 0
    sleep 2
  done
  return 1
}

status=0
for b in "${@:-kafka-3.9 kafka-4 redpanda}"; do
  for broker in $b; do
    $DOCKER rm -f hw05-bench >/dev/null 2>&1
    start_broker "$broker"
    if ! wait_ready; then echo "$broker: broker did not come up"; status=1; continue; fi
    v=$(version "$broker")
    {
      echo "## $broker ($v)"
      echo; echo '```'; $PY smoke_pipeline.py || status=1; echo '```'
      $PY bench_kafka.py "$broker" || status=1
    } 2>&1 | tee "$OUT/$broker.md"
    $DOCKER rm -f hw05-bench >/dev/null
  done
done
exit $status
