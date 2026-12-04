#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${CLUSTER_NAME:-pulse-stream}"
NAMESPACE="${NAMESPACE:-pulse-stream}"

if command -v helm >/dev/null 2>&1 && helm version >/dev/null 2>&1; then
  HELM=(helm)
else
  HELM=(mise x helm@3.16.2 -- helm)
fi

if command -v kind >/dev/null 2>&1 && kind version >/dev/null 2>&1; then
  KIND=(kind)
else
  KIND=(mise x kind@0.33.0 -- kind)
fi

echo "==> [1/5] Building Elixir + Rustler pipeline image..."
docker build -t pulse-stream:latest ./pipeline

echo "==> [2/5] Building Java Quarkus sample emitter image..."
docker build -t pulse-stream-sample-app:latest ./sample-app

echo "==> [3/5] Ensuring kind cluster '${CLUSTER_NAME}' exists..."
if ! "${KIND[@]}" get clusters | grep -qx "${CLUSTER_NAME}"; then
  "${KIND[@]}" create cluster --name "${CLUSTER_NAME}"
fi
kubectl config use-context "kind-${CLUSTER_NAME}"

echo "==> [4/5] Loading images into kind cluster..."
"${KIND[@]}" load docker-image pulse-stream:latest --name "${CLUSTER_NAME}"
"${KIND[@]}" load docker-image pulse-stream-sample-app:latest --name "${CLUSTER_NAME}"

echo "==> [5/5] Deploying Helm chart into namespace '${NAMESPACE}'..."
"${HELM[@]}" upgrade --install pulse-stream ./helm/pulse-stream \
  --namespace "${NAMESPACE}" \
  --create-namespace \
  --wait \
  --timeout 5m

echo ""
echo "==> Deployment complete! Pod status:"
kubectl -n "${NAMESPACE}" get pods -o wide
echo ""
echo "Open the Phoenix LiveView dashboard with:"
echo "  kubectl -n ${NAMESPACE} port-forward svc/pulse-stream 4000:4000"
echo "  open http://localhost:4000"
