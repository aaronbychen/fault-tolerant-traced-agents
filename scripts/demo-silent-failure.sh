#!/usr/bin/env bash
# Final demo, steps 3 and 4.
#   Silent failure: the worker searches last year's policy folder, answers "30 days, eligible", and every step
#   reports success. The check knows the right answer and puts a red span under the search step.
#   Fix and replay: point the worker back at the current policies, replay the same task from Kafka, and print
#   both traces. The replay is a new trace with a link to the broken one.
# On exit it puts the release back as it was (KEDA, current policies). Needs scripts/build-agent.sh first.
set -euo pipefail

PROFILE="${MINIKUBE_PROFILE:-minikube}"
K="minikube -p $PROFILE kubectl --"
HELM="helm --kube-context $PROFILE -n ft2"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TASK_ID="refund-1042-demo-$(date +%s)"
# Run Python inside the agent pod, so the host needs no Python (python3 is a Store stub on Windows).
PY="$K -n ft2 exec -i deploy/agent -- python"

# A pod deleted while still starting up misses SIGTERM and keeps taking tasks until it is killed 30 s later,
# so wait for the old pods to be gone, not just for the new ones to be ready.
wait_for_old_pods() {
  while $K -n ft2 get pods -l app=worker --no-headers 2>/dev/null | grep -q Terminating; do sleep 2; done
}

restore() {
  echo "Restoring the release (KEDA, current policies)..."
  $K -n ft2 set env deploy/worker POLICY_DIR- >/dev/null || true
  $HELM rollback ft2 --wait >/dev/null && echo "Restored."
}

# Point the worker at a policy folder ("" means the current one) and wait until it is consuming again.
use_policies() {
  if [ -n "$1" ]; then $K -n ft2 set env deploy/worker POLICY_DIR="$1" >/dev/null
  else $K -n ft2 set env deploy/worker POLICY_DIR- >/dev/null; fi
  $K -n ft2 rollout status deploy/worker --timeout=180s >/dev/null
  wait_for_old_pods
  sleep 15  # the new pod joins the consumer group and gets the partitions
}

wait_for_answer() {
  for _ in $(seq 1 60); do
    $K -n ft2 logs deploy/worker 2>/dev/null | grep -q "answered $TASK_ID" && return 0
    sleep 1
  done
  echo "FAIL: no worker answered $TASK_ID within 60 s" >&2
  exit 1
}

show_trace() {
  for _ in $(seq 1 12); do
    sleep 5
    TRACE=$($K -n observability exec deploy/grafana -- \
      wget -qO- "http://tempo.observability:3200/api/traces/$1" 2>/dev/null || true)
    [ -n "$TRACE" ] && echo "$TRACE" | $PY -c "$(cat "$ROOT/scripts/trace_tree.py")" "check answer=1" && return 0
  done
  echo "FAIL: trace $1 has no check span" >&2
  exit 1
}

echo "Setting up 1 worker that searches last year's policy folder..."
$HELM upgrade ft2 "$ROOT/charts/ft2" --reuse-values --set worker.autoscaling.mode=none --set worker.replicas=1 --wait >/dev/null
trap restore EXIT
use_policies /app/data/policies_archive

echo
echo "=== Step 3: silent failure ==="
SENT=$(echo "[{\"task_id\": \"$TASK_ID\", \"question\": \"Can I return order 1042 after 20 days?\", \"order_id\": \"1042\",
  \"expected\": {\"answer_contains\": [\"14 days\", \"not eligible\"]}}]" |
  $K -n ft2 exec -i deploy/agent -- sh -c \
    'cat > /tmp/demo-task.json && OTEL_SERVICE_NAME=ft2-producer python -m ft2_agent.producer --file /tmp/demo-task.json')
BROKEN=$(echo "$SENT" | cut -f2)
echo "Sent $TASK_ID, trace $BROKEN. The right answer: 14-day window, so a return after 20 days is not eligible."
wait_for_answer
$K -n ft2 logs deploy/worker | grep "answered $TASK_ID" | sed 's/.*): /Worker answered: /'
show_trace "$BROKEN"

echo
echo "=== Step 4: fix the document and replay ==="
echo "Pointing the worker back at the current policies..."
use_policies ""
FIXED=$($K -n ft2 exec deploy/agent -- env OTEL_SERVICE_NAME=ft2-producer python -m ft2_agent.producer --replay "$TASK_ID" | cut -f2)
echo "Replayed $TASK_ID from Kafka, new trace $FIXED"
wait_for_answer
$K -n ft2 logs deploy/worker | grep "answered $TASK_ID" | sed 's/.*): /Worker answered: /'
show_trace "$FIXED"

echo
echo "OK. Compare in Grafana (Explore -> Tempo): broken $BROKEN, fixed $FIXED"
