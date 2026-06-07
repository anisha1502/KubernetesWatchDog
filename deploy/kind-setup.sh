#!/usr/bin/env bash
#
# One-shot local demo: create a throwaway kind cluster, deploy the chaos
# workloads, and (optionally) install metrics-server so the watchdog can report
# live container memory usage.
#
# Requirements: Docker, kind, kubectl on PATH.
# Usage:
#   ./deploy/kind-setup.sh            # cluster + chaos
#   WITH_METRICS=1 ./deploy/kind-setup.sh   # also install metrics-server
#
set -euo pipefail

CLUSTER="${CLUSTER:-watchdog-demo}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

need() { command -v "$1" >/dev/null 2>&1 || { echo "missing required tool: $1" >&2; exit 1; }; }
need docker; need kind; need kubectl

if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  echo ">> kind cluster '$CLUSTER' already exists"
else
  echo ">> creating kind cluster '$CLUSTER'"
  kind create cluster --name "$CLUSTER"
fi

echo ">> applying chaos workloads"
kubectl apply -f "$HERE/chaos.yaml"

if [[ "${WITH_METRICS:-0}" == "1" ]]; then
  echo ">> installing metrics-server (with --kubelet-insecure-tls for kind)"
  kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
  # kind's kubelet serving certs aren't signed by the cluster CA, so let
  # metrics-server skip TLS verification (fine for a local demo only).
  kubectl -n kube-system patch deployment metrics-server --type=json \
    -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
fi

cat <<EOF

>> done. Watch the chaos develop:
   kubectl get pods,jobs -n data-eng -w

>> run the watchdog out-of-cluster against this cluster:
   cd realcluster
   go mod tidy        # first time only: resolves client-go (needs internet)
   go run . -namespace data-eng -stuck-job-after 30s

>> scrape metrics in another terminal:
   curl localhost:9090/metrics

>> tear down when finished:
   kind delete cluster --name $CLUSTER
EOF
