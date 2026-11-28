#!/usr/bin/env bash
# Install KEDA (pinned) into the keda namespace.
set -euo pipefail

PROFILE="${MINIKUBE_PROFILE:-minikube}"
K="minikube -p $PROFILE kubectl --"
KEDA_VERSION=2.21.0
URL="https://github.com/kedacore/keda/releases/download/v$KEDA_VERSION/keda-$KEDA_VERSION.yaml"

# Server-side apply: KEDA's CRDs are too large for the client-side last-applied annotation.
curl -fsSL "$URL" | $K apply --server-side -f -
$K -n keda rollout status deploy --timeout=300s
