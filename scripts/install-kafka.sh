#!/usr/bin/env bash
# Install the Strimzi operator (pinned) into the kafka namespace, then our Kafka cluster and topics.
set -euo pipefail

PROFILE="${MINIKUBE_PROFILE:-minikube}"
K="minikube -p $PROFILE kubectl --"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
STRIMZI_VERSION=1.3.1
URL="https://github.com/strimzi/strimzi-kafka-operator/releases/download/$STRIMZI_VERSION/strimzi-cluster-operator-$STRIMZI_VERSION.yaml"

$K create namespace kafka --dry-run=client -o yaml | $K apply -f -
# The release manifest leaves most objects namespace-less and hardcodes "myproject" in the
# RoleBindings; -n kafka places the former, sed fixes the latter.
curl -fsSL "$URL" | sed 's/namespace: myproject/namespace: kafka/' | $K apply --server-side -n kafka -f -
$K -n kafka rollout status deploy/strimzi-cluster-operator --timeout=300s

$K apply -f "$ROOT/deploy/kafka/"
echo "Waiting for the Kafka cluster (first start pulls images, can take a few minutes)..."
$K -n kafka wait kafka/ft2 --for=condition=Ready --timeout=600s
$K -n kafka get kafkatopics
