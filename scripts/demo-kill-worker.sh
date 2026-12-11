#!/usr/bin/env bash
# Checkpoint 2 demo: kill a worker mid-task and show that another pod finishes the task in the same trace.
# Runs 2 fixed workers with a slow stub model, sends one task, force-deletes the pod that picked it up,
# waits for another pod to answer, then prints the trace with the pod behind each span.
# On exit it puts the release back as it was (KEDA, normal speed). Needs scripts/build-agent.sh first.
#
# GRACEFUL=1 sends SIGTERM instead (a normal kubectl delete): the pod should finish the task itself,
# commit, and leave, so no other pod runs it again. Each run appends a line to results/recovery.csv.
set -euo pipefail

PROFILE="${MINIKUBE_PROFILE:-minikube}"
K="minikube -p $PROFILE kubectl --"
HELM="helm --kube-context $PROFILE -n ft2"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TASK_ID="kill-demo-$(date +%s)"
# Each stub model call sleeps this long, so the task is still running when we kill the pod.
LATENCY_MS="${STUB_LATENCY_MS:-3000}"
GRACEFUL="${GRACEFUL:-0}"
MODE=$([ "$GRACEFUL" = 1 ] && echo graceful || echo hard)
mkdir -p "$ROOT/results"
VICTIM_LOG="$(mktemp)"
# Run Python inside the agent pod, so the host needs no Python (python3 is a Store stub on Windows).
PY="$K -n ft2 exec -i deploy/agent -- python"

# A pod deleted while still starting up misses SIGTERM and keeps taking tasks until it is killed 30 s later,
# so wait for the old pods to be gone, not just for the new ones to be ready.
wait_for_old_pods() {
  while $K -n ft2 get pods -l app=worker --no-headers 2>/dev/null | grep -q Terminating; do sleep 2; done
}

terminating_or_extra() {
  local pods; pods=$($K -n ft2 get pods -l app=worker --no-headers 2>/dev/null)
  echo "$pods" | grep -q Terminating && return 0
  [ "$(echo "$pods" | grep -c Running)" != 2 ]
}

restore() {
  echo "Restoring the release (KEDA, normal stub speed)..."
  $K -n ft2 set env deploy/worker STUB_LATENCY_MS- >/dev/null || true
  $HELM rollback ft2 --wait >/dev/null && echo "Restored."
}

echo "Setting up 2 workers with a ${LATENCY_MS} ms stub model..."
$HELM upgrade ft2 "$ROOT/charts/ft2" --reuse-values --set worker.autoscaling.mode=none --set worker.replicas=2 --wait >/dev/null
trap restore EXIT
$K -n ft2 set env deploy/worker STUB_LATENCY_MS="$LATENCY_MS" >/dev/null
$K -n ft2 rollout status deploy/worker --timeout=180s >/dev/null
wait_for_old_pods
sleep 15  # both new pods join the consumer group and split the partitions
# An old pod can start terminating after the first check, and one deleted while starting keeps taking tasks
# for 30 s. Check again until exactly 2 Running pods and nothing Terminating are left.
while terminating_or_extra; do sleep 3; done
$K -n ft2 get pods -l app=worker

echo
echo "Sending task $TASK_ID..."
SENT=$(echo "[{\"task_id\": \"$TASK_ID\", \"question\": \"Can I return order 1042 after 20 days?\"}]" |
  $K -n ft2 exec -i deploy/agent -- sh -c \
    'cat > /tmp/demo-task.json && OTEL_SERVICE_NAME=ft2-producer python -m ft2_agent.producer --file /tmp/demo-task.json')
TRACE_ID=$(echo "$SENT" | cut -f2)
echo "trace $TRACE_ID"

VICTIM=""
for _ in $(seq 1 40); do
  for pod in $($K -n ft2 get pods -l app=worker --field-selector=status.phase=Running -o name); do
    $K -n ft2 logs "$pod" 2>/dev/null | grep -q "picked up $TASK_ID" && VICTIM="$pod"
  done
  [ -n "$VICTIM" ] && break
  sleep 0.5
done
[ -n "$VICTIM" ] || { echo "FAIL: no worker picked up $TASK_ID" >&2; exit 1; }

# Follow the victim's log before stopping it: a gracefully stopped pod may answer and disappear between polls.
$K -n ft2 logs -f "$VICTIM" > "$VICTIM_LOG" 2>/dev/null &
LOG_PID=$!
sleep 1
if [ "$GRACEFUL" = 1 ]; then
  echo "Stopping ${VICTIM#pod/} mid-task with SIGTERM (graceful shutdown)..."
  $K -n ft2 delete "$VICTIM" --wait=false >/dev/null 2>&1
else
  echo "Killing ${VICTIM#pod/} mid-task (no graceful shutdown, like a crash)..."
  $K -n ft2 delete "$VICTIM" --grace-period=0 --force >/dev/null 2>&1
fi
KILLED_AT=$(date +%s)

RESCUER=""
for _ in $(seq 1 60); do
  grep -q "answered $TASK_ID" "$VICTIM_LOG" && RESCUER="$VICTIM"
  for pod in $($K -n ft2 get pods -l app=worker -o name); do
    [ "$pod" = "$VICTIM" ] && continue
    $K -n ft2 logs "$pod" 2>/dev/null | grep -q "answered $TASK_ID" && RESCUER="$pod"
  done
  [ -n "$RESCUER" ] && break
  sleep 1
done
[ -n "$RESCUER" ] || { echo "FAIL: no worker answered $TASK_ID within 60 s" >&2; exit 1; }
SECS=$(( $(date +%s) - KILLED_AT ))
kill "$LOG_PID" 2>/dev/null || true
# How many pods answered it: 1 is expected either way (hard kill: the retry only, graceful: the victim only).
RUNS=$(grep -c "answered $TASK_ID" "$VICTIM_LOG" || true)
for pod in $($K -n ft2 get pods -l app=worker -o name); do
  [ "$pod" = "$VICTIM" ] && continue
  N=$($K -n ft2 logs "$pod" 2>/dev/null | grep -c "answered $TASK_ID" || true)
  RUNS=$(( RUNS + N ))
done
WHO=$([ "$RESCUER" = "$VICTIM" ] && echo same-pod || echo other-pod)
echo "${RESCUER#pod/} ($WHO) finished the task $SECS s after the $MODE stop. Answered $RUNS time(s)."
[ -f "$ROOT/results/recovery.csv" ] || echo "time,mode,task_id,trace_id,seconds_to_answer,finished_by,answers" > "$ROOT/results/recovery.csv"
echo "$(date +%Y-%m-%dT%H:%M:%S),$MODE,$TASK_ID,$TRACE_ID,$SECS,$WHO,$RUNS" >> "$ROOT/results/recovery.csv"

echo
echo "Waiting for both attempts in Tempo..."
for _ in $(seq 1 12); do
  sleep 5
  TRACE=$($K -n observability exec deploy/grafana -- \
    wget -qO- "http://tempo.observability:3200/api/traces/$TRACE_ID" 2>/dev/null || true)
  [ -n "$TRACE" ] || continue
  # Hard kill: exits 0 once the trace holds both attempts' poll spans. Graceful: once the finished agent run is in.
  if [ "$GRACEFUL" = 1 ]; then WANT="invoke_agent support-agent=1"; else WANT="poll agent-tasks=2"; fi
  if echo "$TRACE" | $PY -c "$(cat "$ROOT/scripts/trace_tree.py")" "$WANT"; then
    echo "OK: trace $TRACE_ID ($MODE stop). Grafana: Explore -> Tempo -> paste the ID."
    exit 0
  fi
done
echo "FAIL: trace $TRACE_ID does not show the expected spans ($WANT)" >&2
exit 1
