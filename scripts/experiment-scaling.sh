#!/usr/bin/env bash
# Scaling experiment: send a burst of tasks, then record the backlog and the worker count about every 1.5 s until
# the backlog drains, plus TAIL_S more seconds to see scale-in. Writes results/<run>.csv and appends one
# line to results/scaling-summary.csv. Needs scripts/build-agent.sh first.
#
#   scripts/experiment-scaling.sh keda 300        # KEDA on consumer lag, 0..4 workers
#   scripts/experiment-scaling.sh hpa 300         # HPA on CPU, 1..4 workers
#   scripts/experiment-scaling.sh none 300 2      # fixed 2 workers (throughput runs)
#
# STUB_LATENCY_MS (default 300) slows each model call so a backlog builds up.
# STUB_CPU_MS (default 0) adds busy CPU per call, to give the HPA something to react to.
# TAIL_S (default 90) is how long to keep sampling after the backlog reaches 0 (KEDA cooldown is 60 s).
# On exit the release goes back to KEDA at normal stub speed.
set -euo pipefail

USAGE="usage: $0 keda|hpa|none COUNT [REPLICAS]"
MODE="${1:?$USAGE}"
COUNT="${2:?$USAGE}"
REPLICAS="${3:-1}"
case "$MODE" in keda|hpa|none) ;; *) echo "$USAGE" >&2; exit 1 ;; esac
LATENCY_MS="${STUB_LATENCY_MS:-300}"
CPU_MS="${STUB_CPU_MS:-0}"
TAIL_S="${TAIL_S:-90}"

PROFILE="${MINIKUBE_PROFILE:-minikube}"
K="minikube -p $PROFILE kubectl --"
HELM="helm --kube-context $PROFILE -n ft2"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

LABEL="$MODE"
[ "$MODE" = none ] && LABEL="fixed$REPLICAS"
RUN="$LABEL-$COUNT-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$ROOT/results"
CSV="$ROOT/results/$RUN.csv"
SUMMARY="$ROOT/results/scaling-summary.csv"

# Backlog straight from Kafka (not Prometheus), read once a second by one long-running Python process in the
# agent pod (kafka-consumer-groups.sh starts a JVM per call, which takes seconds). Backlog = end offset minus
# the group's committed offset, summed over partitions. A partition the group never committed on counts from its
# start, the same as KEDA's offsetResetPolicy: earliest. committed() reads offsets without joining the group.
LAG_PY=$(cat <<'PY'
import os, time
from confluent_kafka import Consumer, TopicPartition
topic = os.environ.get("KAFKA_TOPIC", "agent-tasks")
c = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
              "group.id": os.environ.get("KAFKA_GROUP_ID", "agent-workers"), "enable.auto.commit": False})
parts = [TopicPartition(topic, p) for p in c.list_topics(topic, timeout=10).topics[topic].partitions]
while True:
    total = 0
    for tp in c.committed(parts, timeout=10):
        low, high = c.get_watermark_offsets(tp, timeout=10, cached=False)
        total += max(0, high - (tp.offset if tp.offset >= 0 else low))
    print(total, flush=True)
    time.sleep(1)
PY
)
LAG_FILE="$(mktemp)"
LAG_PID=""
start_lag_reader() {
  $K -n ft2 exec deploy/agent -- python -u -c "$LAG_PY" > "$LAG_FILE" 2>/dev/null &
  LAG_PID=$!
  for _ in $(seq 1 30); do [ -s "$LAG_FILE" ] && return 0; sleep 1; done
  echo "FAIL: could not read the backlog from Kafka" >&2; exit 1
}
lag() {
  local v
  kill -0 "$LAG_PID" 2>/dev/null || { echo "FAIL: the backlog reader stopped" >&2; exit 1; }
  v=$(tail -n 2 "$LAG_FILE" | grep -E '^[0-9]+$' | tail -n 1)
  echo "${v:-0}"
}
# Desired and ready worker counts in one call. Both fields are omitted (empty) at zero.
workers() {
  local out
  out=$($K -n ft2 get deploy worker -o jsonpath='{.spec.replicas},{.status.readyReplicas}')
  D=${out%%,*}; R=${out#*,}; D=${D:-0}; R=${R:-0}
}
ready() { workers; echo "$R"; }
terminating() { $K -n ft2 get pods -l app=worker --no-headers 2>/dev/null | grep -q Terminating; }

restore() {
  [ -n "$LAG_PID" ] && kill "$LAG_PID" 2>/dev/null || true
  rm -f "$LAG_FILE"
  echo "Restoring the release (KEDA, normal stub speed)..."
  $HELM upgrade ft2 "$ROOT/charts/ft2" --reuse-values --set worker.autoscaling.mode=keda --wait >/dev/null || true
  $K -n ft2 set env deploy/worker STUB_LATENCY_MS- STUB_CPU_MS- >/dev/null || true
  echo "Restored."
}

echo "Run $RUN: mode=$MODE count=$COUNT stub latency=${LATENCY_MS} ms cpu=${CPU_MS} ms"
trap restore EXIT
if [ "$MODE" = none ]; then
  $HELM upgrade ft2 "$ROOT/charts/ft2" --reuse-values \
    --set worker.autoscaling.mode=none --set worker.replicas="$REPLICAS" --wait >/dev/null
  START=$REPLICAS
else
  $HELM upgrade ft2 "$ROOT/charts/ft2" --reuse-values --set worker.autoscaling.mode="$MODE" --wait >/dev/null
  START=$([ "$MODE" = keda ] && echo 0 || echo 1)
  # An HPA never scales a Deployment up from 0 replicas (it treats 0 as "scaling disabled"), and KEDA
  # leaves the workers at 0 when idle. So after switching from KEDA, give the HPA its one worker to start from.
  if [ "$MODE" = hpa ] && [ "$($K -n ft2 get deploy worker -o jsonpath='{.spec.replicas}')" = 0 ]; then
    echo "Workers are at 0 (left by KEDA), and an HPA never scales up from 0: setting 1 replica."
    $K -n ft2 scale deploy/worker --replicas=1 >/dev/null
  fi
fi
$K -n ft2 set env deploy/worker STUB_LATENCY_MS="$LATENCY_MS" STUB_CPU_MS="$CPU_MS" >/dev/null
$K -n ft2 rollout status deploy/worker --timeout=180s >/dev/null
start_lag_reader

echo "Waiting for an empty backlog and $START ready worker(s) (KEDA needs its 60 s cooldown to reach 0)..."
wait_for_start() {
  local start=$SECONDS
  while [ "$(lag)" != 0 ] || [ "$(ready)" != "$START" ] || terminating; do
    if (( SECONDS - start > 600 )); then
      echo "FAIL: backlog=$(lag) ready=$(ready), wanted 0 and $START" >&2; exit 1
    fi
    sleep 5
  done
}
wait_for_start
sleep 10        # running workers finish joining the consumer group
wait_for_start  # and no old pod started terminating in the meantime (a pod deleted while starting keeps consuming)

echo "Sending $COUNT tasks..."
T0=$(date +%s)
$K -n ft2 exec deploy/agent -- sh -c "OTEL_SERVICE_NAME=ft2-producer python -m ft2_agent.producer --count $COUNT" >/dev/null

echo "t_s,backlog,desired,ready" > "$CSV"
DRAINED=""
while :; do
  T=$(( $(date +%s) - T0 ))
  L=$(lag); workers
  [ -n "$L" ] || exit 1
  echo "$T,$L,$D,$R" >> "$CSV"
  printf '\r  t=%4ss  backlog=%5s  workers desired=%s ready=%s   ' "$T" "$L" "$D" "$R"
  if [ -z "$DRAINED" ] && (( T > 5 )) && [ "$L" = 0 ]; then DRAINED=$T; fi
  if [ -n "$DRAINED" ] && (( T - DRAINED >= TAIL_S )); then break; fi
  if (( T > 1800 )); then echo; echo "FAIL: backlog not drained after 30 min" >&2; exit 1; fi
  sleep 1
done
echo

# first_up: first sample with more ready workers than at the start. peak and when it was first reached.
# back_to_start: first sample after the drain with the starting worker count again (empty if not within TAIL_S).
read -r FIRST_UP PEAK T_PEAK BACK < <(awk -F, -v s="$START" -v d="$DRAINED" '
  NR > 1 {
    if (first == "" && $4 > s) first = $1
    if ($4 > peak) { peak = $4; tpeak = $1 }
    if (back == "" && $1 >= d && $4 == s) back = $1
  }
  END { print (first == "" ? "-" : first), peak + 0, (tpeak == "" ? "-" : tpeak), (back == "" ? "-" : back) }' "$CSV")
RATE=$(awk -v c="$COUNT" -v d="$DRAINED" 'BEGIN { printf "%.2f", c / d }')

[ -f "$SUMMARY" ] || echo "run,mode,replicas,count,latency_ms,cpu_ms,start_workers,first_scale_up_s,peak_workers,time_to_peak_s,drain_s,tasks_per_s,back_to_start_s" > "$SUMMARY"
echo "$RUN,$MODE,$([ "$MODE" = none ] && echo "$REPLICAS" || echo -),$COUNT,$LATENCY_MS,$CPU_MS,$START,$FIRST_UP,$PEAK,$T_PEAK,$DRAINED,$RATE,$BACK" >> "$SUMMARY"

echo "Result: drained $COUNT tasks in ${DRAINED} s (${RATE} tasks/s). Workers $START -> peak $PEAK at ${T_PEAK} s (first scale-up at ${FIRST_UP} s), back to $START at ${BACK} s."
echo "Samples: $CSV"
echo "Summary line appended to $SUMMARY"
