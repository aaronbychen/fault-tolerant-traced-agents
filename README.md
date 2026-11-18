# Fault Tolerant Traced Agents

Contributors: Aaron Chen, Tim Yang, Richard Li, Josh Li

## Local cluster quickstart

Requires Docker, minikube, Helm 4, and a bash shell (Git Bash on Windows).

```bash
scripts/cluster-up.sh                                  # minikube: 4 CPUs, 6 GB (override MINIKUBE_CPUS / MINIKUBE_MEMORY)
minikube kubectl -- apply -f deploy/observability/     # OTel Collector, Tempo, Prometheus, kube-state-metrics, Grafana
scripts/smoke-trace.sh                                 # send test traces and confirm they land in Tempo
scripts/install-kafka.sh                               # Strimzi operator + single-node KRaft Kafka + topics
scripts/install-keda.sh                                # KEDA (needed before the chart, which creates a ScaledObject)
scripts/smoke-keda.sh                                  # check KEDA scales a test Deployment 0 -> 4 -> 0 on Kafka lag
scripts/build-agent.sh                                 # build the image, helm upgrade --install charts/ft2 into namespace ft2
scripts/smoke-agent.sh                                 # send one task, print its trace from Tempo
scripts/smoke-metrics.sh                               # check Prometheus has the lag, workers and latency series
```

Open Grafana and go to Explore → Tempo:

```bash
minikube kubectl -- -n observability port-forward svc/grafana 3000:3000   # http://localhost:3000
```

`scripts/smoke-agent.sh "How long does express shipping take for order 1044?"` asks a different question.

Using a non-default minikube profile? Prefix the scripts with `MINIKUBE_PROFILE=<name>`. `scripts/measure-memory.sh` reports node and per-pod memory usage.

## Helm chart (`charts/ft2`)

One release, `ft2` in namespace `ft2`, holds the HTTP agent and the Kafka workers. `scripts/build-agent.sh` passes extra args to helm:

```bash
scripts/build-agent.sh --set worker.autoscaling.mode=hpa                              # HPA on CPU instead of KEDA
scripts/build-agent.sh --set worker.autoscaling.mode=none --set worker.replicas=2     # fixed worker count
scripts/build-agent.sh --set stubModel=false                                          # real model (needs the llm-api Secret)
```

The contracts the code must meet (ports, env vars, worker commit and shutdown rules) are in `charts/ft2/values.yaml`.

## Agent code

The agent runs a stub model by default (`STUB_MODEL=1`), so no API key is needed. Run its tests locally with Python 3.12:

```bash
cd agent && python3.12 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt && .venv/bin/pytest
```

## Endpoints inside the cluster

- OTLP: `otel-collector.observability:4317` (gRPC) or `:4318` (HTTP)
- Prometheus: `prometheus.observability:9090`; dashboard queries in `docs/metrics.md`
- Kafka: `ft2-kafka-bootstrap.kafka:9092`, topic `agent-tasks` (8 partitions), consumer group `agent-workers`, message format in `docs/task-message.md`
- Agent: `agent.ft2:8000`
