#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

kubectl delete -f "$ROOT_DIR/k8s/envoy/httproute.yaml" --ignore-not-found
kubectl delete -f "$ROOT_DIR/k8s/envoy/backendtrafficpolicy.yaml" --ignore-not-found
kubectl delete -f "$ROOT_DIR/k8s/envoy/gateway.yaml" --ignore-not-found

helm uninstall eg -n envoy-gateway-system || true
