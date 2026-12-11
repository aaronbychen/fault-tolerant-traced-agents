#!/usr/bin/env bash
# Check Prometheus scrapes every source and has the series the dashboards use.
set -euo pipefail

PROFILE="${MINIKUBE_PROFILE:-minikube}"
K="minikube -p $PROFILE kubectl --"
FAIL=0

# Count of series a PromQL query returns, run through the Grafana pod (it has wget).
series() {
  $K -n observability exec deploy/grafana -- wget -qO- \
    "http://prometheus.observability:9090/api/v1/query?query=$1" | grep -o '"metric"' | wc -l
}

check() {  # label, url-encoded query
  local n; n=$(series "$2")
  if [ "$n" -gt 0 ]; then echo "  ok    $1 ($n series)"; else echo "  MISSING $1"; FAIL=1; fi
}

echo "Scrape targets up:"
for job in prometheus kube-state-metrics keda-operator kafka-exporter; do
  check "$job" "up%7Bjob%3D%22$job%22%7D%3D%3D1"
done

echo "Dashboard series:"
check "worker replicas"   'kube_deployment_status_replicas%7Bnamespace%3D%22ft2%22%2Cdeployment%3D%22worker%22%7D'
check "consumer lag"      'kafka_consumergroup_lag'
check "span latency"      'traces_spanmetrics_latency_bucket'
echo "(span latency needs at least one traced task, e.g. scripts/smoke-agent.sh)"

echo "Grafana dashboard:"
if $K -n observability exec deploy/grafana -- wget -qO- http://localhost:3000/api/dashboards/uid/ft2-overview 2>/dev/null | grep -q '"title":"FT2 overview"'; then
  echo "  ok    FT2 overview is provisioned"
else
  echo "  MISSING FT2 overview (apply deploy/observability/ and restart deploy/grafana)"; FAIL=1
fi

exit $FAIL
