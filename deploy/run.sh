#!/usr/bin/env bash
set -euo pipefail
cd -P "$(dirname "$0")/.."
export TAG=$(basename "$PWD")
dc(){ docker compose -p iotprod --env-file "$HOME/iot/runtime.env" -f compose.prod.yml "$@"; }
if [[ $# -gt 0 ]]; then dc "$@"; exit; fi
dc up -d --wait --wait-timeout 360 postgres zookeeper broker broker2 broker3
for topic in kafka-topic-postgress kafka-topic-postgress-dlq; do
  dc exec -T broker kafka-topics --bootstrap-server broker:9092 --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 3
  dc exec -T broker kafka-topics --bootstrap-server broker:9092 --describe --topic "$topic"
done
dc up -d --no-build --wait --wait-timeout 360 --scale consumer=3
dc exec -T postgres psql -U postgres_user -d postgres -c 'SELECT 1 FROM telemtry_data LIMIT 1'
for i in {1..24}; do
  if curl -fsS http://localhost:3000/api/health >/dev/null &&
     curl -fsS http://localhost:9090/-/ready >/dev/null &&
     curl -fsS http://localhost:9308/metrics > metrics.tmp &&
     grep -Eq '^kafka_brokers 3(\.0+)?$' metrics.tmp &&
     dc exec -T broker kafka-consumer-groups --bootstrap-server broker:9092 --describe --group iot-consumer-group --state --timeout 30000 | grep -Eq "Stable[[:space:]]+3[[:space:]]*$"; then
    rm -f metrics.tmp
    ln -sfn "$PWD" "$HOME/iot/current"
    dc ps
    exit 0
  fi
  sleep 5
done
dc logs --tail=20 consumer kafka-exporter
exit 1
