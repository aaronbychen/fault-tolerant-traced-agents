#!/usr/bin/env bash
# Verify KEDA scales a Deployment 0 -> 4 on Kafka lag and back to 0, without the worker code.
set -euo pipefail

PROFILE="${MINIKUBE_PROFILE:-minikube}"
K="minikube -p $PROFILE kubectl --"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BROKER="$K -n kafka exec -i ft2-dual-role-0 --"
MESSAGES=40

# .status.replicas is omitted (empty) at zero.
replicas() { local r; r=$($K -n ft2 get deploy keda-smoke -o jsonpath='{.status.replicas}'); echo "${r:-0}"; }

wait_for_replicas() {  # target, timeout seconds
  local start=$SECONDS
  while [ "$(replicas)" != "$1" ]; do
    if (( SECONDS - start > $2 )); then echo "FAIL: replicas=$(replicas), wanted $1" >&2; exit 1; fi
    sleep 2
  done
  echo "  replicas=$1 after $((SECONDS - start))s"
}

$K apply -f "$ROOT/deploy/smoke/keda-smoke.yaml" >/dev/null
$K -n ft2 wait scaledobject/keda-smoke --for=condition=Ready --timeout=60s >/dev/null
# Start from an empty backlog: move the group to the end of the topic.
$BROKER bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group keda-smoke \
  --topic keda-smoke --reset-offsets --to-latest --execute >/dev/null
echo "Waiting for 0 replicas..."
wait_for_replicas 0 120

echo "Producing $MESSAGES messages (lagThreshold 5, max 4 replicas)..."
seq 1 "$MESSAGES" | $BROKER bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic keda-smoke
wait_for_replicas 4 120

echo "Draining the backlog (offset reset), expecting scale to zero after the 30s cooldown..."
$BROKER bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group keda-smoke \
  --topic keda-smoke --reset-offsets --to-latest --execute >/dev/null
wait_for_replicas 0 180

# Delete by name: the manifest also declares the shared ft2 namespace, which must stay.
$K -n ft2 delete scaledobject/keda-smoke deploy/keda-smoke --ignore-not-found >/dev/null
echo "OK: KEDA scaled 0 -> 4 -> 0 on Kafka lag"
