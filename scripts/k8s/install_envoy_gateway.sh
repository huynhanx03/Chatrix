#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

helm repo add gateway-helm https://helm.gateway.envoyproxy.io
helm repo update

helm upgrade --install eg gateway-helm/gateway-helm \
  --namespace envoy-gateway-system \
  --create-namespace

kubectl wait --for=condition=Available deployment/eg-envoy-gateway -n envoy-gateway-system --timeout=180s

kubectl apply -f "$ROOT_DIR/k8s/envoy/gateway.yaml"
kubectl apply -f "$ROOT_DIR/k8s/envoy/httproute.yaml"
kubectl apply -f "$ROOT_DIR/k8s/envoy/backendtrafficpolicy.yaml"

echo "Envoy Gateway installed. Check:"
echo "  kubectl get gateway -n chatrix"
echo "  kubectl get httproute -n chatrix"
