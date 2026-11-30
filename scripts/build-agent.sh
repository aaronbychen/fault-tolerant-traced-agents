#!/usr/bin/env bash
# Build the agent image straight into minikube's container runtime, then install or upgrade
# our Helm chart (agent + workers). Extra args go to helm, e.g.:
#   scripts/build-agent.sh --set worker.autoscaling.mode=hpa
set -euo pipefail

PROFILE="${MINIKUBE_PROFILE:-minikube}"
K="minikube -p $PROFILE kubectl --"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

command -v helm >/dev/null || { echo "helm not found: install Helm 4 (https://helm.sh/docs/intro/install/)" >&2; exit 1; }

minikube -p "$PROFILE" image build -t ft2-agent:dev "$ROOT/agent"
helm upgrade --install ft2 "$ROOT/charts/ft2" --namespace ft2 --create-namespace \
  --kube-context "$PROFILE" --wait "$@"
# The tag stays :dev, so restart to pick up the image we just built.
$K -n ft2 rollout restart deploy/agent deploy/worker
$K -n ft2 rollout status deploy/agent --timeout=120s
