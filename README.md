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
scripts/demo-kill-worker.sh                            # kill a worker mid-task, print the trace showing another pod finish it
scripts/demo-silent-failure.sh                         # stale policy gives a wrong answer, the check marks search red; fix, replay, compare
```

Open Grafana: Dashboards → FT2 → **FT2 overview** shows backlog, workers, throughput, latency and failed spans; Explore → Tempo shows single traces:

```bash
minikube kubectl -- -n observability port-forward svc/grafana 3000:3000   # http://localhost:3000
```

`scripts/smoke-agent.sh "How long does express shipping take for order 1044?"` asks a different question.

## Experiments

```bash
scripts/experiment-scaling.sh keda 300          # 300-task burst; samples backlog and workers to results/
scripts/experiment-scaling.sh hpa 300           # HPA on CPU (STUB_CPU_MS=200 gives it CPU to react to)
scripts/experiment-scaling.sh none 300 2        # fixed 2 workers
GRACEFUL=1 scripts/demo-kill-worker.sh          # SIGTERM instead of a hard kill; both modes log to results/recovery.csv
python3 scripts/plot_scaling.py results results/scaling.pdf   # KEDA vs HPA figure (needs matplotlib)
```

Each run appends one line to `results/scaling-summary.csv`. The runs behind the final report, with the machine they ran on, are in `docs/results/`.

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

The agent runs a stub model by default (`STUB_MODEL=1`), so no API key is needed. A real model runs through any OpenAI-compatible Chat Completions API (`ChatCompletionsModel` in `ft2_agent/llm.py`):

```bash
# On the cluster: key in a Secret, model in the chart
minikube kubectl -- -n ft2 create secret generic llm-api --from-literal=api-key="$LLM_API_KEY"
scripts/build-agent.sh --set stubModel=false --set llm.model=<model> --set llm.reasoningEffort=none
#   another OpenAI-compatible API: also --set llm.baseUrl=<API base URL>

# Locally, the seeded-fault experiment against the real model
cd agent && LLM_API_KEY=... LLM_MODEL=<model> [LLM_BASE_URL=...] .venv/bin/python -m ft2_agent.diagnosis --model real
```

Keep the scaling and recovery experiments on the stub: their timings would then measure the provider, not the cluster. Run its tests locally with Python 3.12:

```bash
cd agent && python3.12 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt && .venv/bin/pytest
```

Seeded faults (`stale_policy`, `wrong_order`, `model_ignores_tools`, see `docs/task-message.md`) test whether the answer check catches a wrong answer and marks the step that broke:

```bash
cd agent && .venv/bin/python -m ft2_agent.diagnosis --out ../docs/results/diagnosis.csv   # in-process, no cluster
python -m ft2_agent.producer --fault wrong_order    # on the cluster: the test tasks, each with the fault
```

## Endpoints inside the cluster

- OTLP: `otel-collector.observability:4317` (gRPC) or `:4318` (HTTP)
- Prometheus: `prometheus.observability:9090`; dashboard queries in `docs/metrics.md`
- Kafka: `ft2-kafka-bootstrap.kafka:9092`, topic `agent-tasks` (8 partitions), consumer group `agent-workers`, message format in `docs/task-message.md`
- Agent: `agent.ft2:8000`

## Kafka producer and worker

Each task is one trace: the producer writes the trace context into the message headers, and the worker continues it, so Tempo shows `send` (producer), then `poll` and `process` (worker), then the agent spans. The worker commits only after a task finishes. If a worker is killed mid-task, another worker runs the task again, and that run shows up as a second `poll` span in the same trace. The Helm chart runs the worker; to publish tasks from a pod or your machine:

```bash
python -m ft2_agent.producer               # the test tasks; prints each task_id and trace_id
python -m ft2_agent.producer --count 50    # a burst of 50, each with its own task_id
python -m ft2_agent.producer --replay refund-1042   # send that task again from Kafka, in a new trace linked to the first
minikube kubectl -- -n ft2 exec deploy/agent -- python -m ft2_agent.producer --count 600   # from the cluster; ~600 tasks reach 4 workers with the stub model
```

Both read `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`; the chart sets it in both pods) and `KAFKA_TOPIC` (`agent-tasks`). The worker also reads `KAFKA_GROUP_ID` (`agent-workers`) and `KAFKA_SESSION_TIMEOUT_MS` (`10000`), which is how long a killed worker's partitions wait before another worker takes them over.

To run it on your machine without the cluster's Kafka, use a single-node broker and send spans to the minikube Collector:

```bash
docker run -d --name ft2-kafka -p 9092:9092 apache/kafka:4.1.0
docker exec ft2-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic agent-tasks --partitions 4
kubectl --context minikube -n observability port-forward svc/otel-collector 4317:4317 &
cd agent && export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 STUB_LATENCY_MS=3000
OTEL_SERVICE_NAME=ft2-worker OTEL_RESOURCE_ATTRIBUTES=k8s.pod.name=worker-a .venv/bin/python -m ft2_agent.worker &
OTEL_SERVICE_NAME=ft2-producer .venv/bin/python -m ft2_agent.producer
```
