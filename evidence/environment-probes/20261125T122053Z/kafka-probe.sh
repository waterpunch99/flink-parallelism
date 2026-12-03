#!/usr/bin/env bash
# 공식 Kafka 이미지 내부에서 loopback만 사용한다
set -euo pipefail
cd /opt/kafka/bin
/etc/kafka/docker/run > /tmp/kafka-probe.log 2>&1 &
broker=$!
trap 'kill "$broker" 2>/dev/null || true' EXIT
export KAFKA_HEAP_OPTS="-Xms32m -Xmx128m"
for attempt in {1..30}; do
    if (echo > /dev/tcp/127.0.0.1/9092) 2>/dev/null; then break; fi
    if ! kill -0 "$broker"; then tail -30 /tmp/kafka-probe.log; exit 1; fi
    sleep 1
done
./kafka-topics.sh --version
./kafka-topics.sh --bootstrap-server localhost:9092 --create --topic fpb-kafka-probe --partitions 2 --replication-factor 1
printf 'one\ntwo\nthree\n' | ./kafka-console-producer.sh --bootstrap-server localhost:9092 --topic fpb-kafka-probe --producer-property acks=all
rows=$(./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic fpb-kafka-probe --from-beginning --max-messages 3 --timeout-ms 10000)
echo "$rows"
[[ "$(sort <<< "$rows")" == $'one\nthree\ntwo' ]]
./kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic fpb-kafka-probe --time latest
