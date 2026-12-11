# Metrics for the dashboards

Prometheus (`prometheus.observability:9090`, Grafana datasource uid `prometheus`) scrapes every 5s. `scripts/smoke-metrics.sh` checks that all sources are up.

The queries below are provisioned as the **FT2 overview** dashboard (Grafana, Dashboards, FT2 folder), defined in `deploy/observability/grafana-dashboards.yaml`. Its failed-spans panel also shows silent failures, because a red `check answer` span counts as an error.

| Source | What it gives us |
|---|---|
| Strimzi Kafka Exporter | `kafka_consumergroup_lag` per group, topic, partition |
| KEDA operator | `keda_scaler_metrics_value` (the lag KEDA scales on), `keda_scaler_active` |
| kube-state-metrics | Deployment, pod and HPA state |
| Tempo metrics-generator | `traces_spanmetrics_*` per service and span name, plus service-graph metrics |

## Lag

```promql
# Backlog the workers still have to process (works in KEDA and HPA mode)
sum(kafka_consumergroup_lag{consumergroup="agent-workers", topic="agent-tasks"})

# What KEDA sees and scales on (KEDA mode only)
keda_scaler_metrics_value{scaledObject="worker"}
```

The exporter only reports a group after its first commit, so `agent-workers` appears once a worker has finished a task.

## Workers

```promql
kube_deployment_status_replicas{namespace="ft2", deployment="worker"}        # running
kube_deployment_spec_replicas{namespace="ft2", deployment="worker"}          # desired (what the autoscaler asked for)
kube_horizontalpodautoscaler_status_desired_replicas{horizontalpodautoscaler="worker"}   # HPA mode
sum(kube_pod_container_status_restarts_total{namespace="ft2", container="worker"})      # crashes and kills
```

## Latency and throughput

Span names come from the agent's tracing: `invoke_agent support-agent` is one whole task, `chat stub-model` a model call, `execute_tool <name>` a tool call.

```promql
# p50 / p95 task latency
histogram_quantile(0.95, sum by (le) (rate(traces_spanmetrics_latency_bucket{span_name="invoke_agent support-agent"}[1m])))

# p95 per step, to see which step is slow
histogram_quantile(0.95, sum by (le, span_name) (rate(traces_spanmetrics_latency_bucket{service="ft2-worker"}[1m])))

# Tasks finished per second (throughput experiment)
sum(rate(traces_spanmetrics_calls_total{span_name="invoke_agent support-agent"}[1m]))

# Failed spans per second
sum by (span_name) (rate(traces_spanmetrics_calls_total{status_code="STATUS_CODE_ERROR"}[1m]))
```

Use `service="ft2-agent"` for tasks sent over HTTP and `service="ft2-worker"` for tasks from Kafka. Latency panels can show exemplars, which link to the matching trace in Tempo.
