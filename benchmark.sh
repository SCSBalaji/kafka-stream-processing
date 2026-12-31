#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p benchmark-results
stamp=$(date +%Y%m%d-%H%M%S)
name="iot-bench-$stamp"
log="benchmark-results/$stamp"
docker compose build consumer
export MSYS_NO_PATHCONV=1
root=$(pwd)
if command -v cygpath >/dev/null; then root=$(cygpath -m "$root"); fi
echo 'time,container,cpu,memory' > "$log-stats.csv"
sample_resources() {
  while true; do
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' |
      awk -v n="$name" -v d="$(date +%T)" -F, '$1==n || $1=="postgres" || $1=="broker" || $1~/^kafka-broker-[23]$/ {print d "," $0}' >> "$log-stats.csv"
    sleep 5
  done
}
sample_resources &
sampler=$!
trap 'kill "$sampler" 2>/dev/null || true' EXIT
docker compose run --rm --no-deps -T --name "$name" \
  -v "$root/dataset:/input:ro" -v "$root/benchmark-results:/results" \
  consumer python -u bench.py "$@" 2>&1 | tee "$log.log"
