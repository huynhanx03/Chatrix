#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

kubectl delete -f "$ROOT_DIR/k8s/hpa.yaml" --ignore-not-found
kubectl delete -f "$ROOT_DIR/k8s/pdb.yaml" --ignore-not-found
kubectl delete -f "$ROOT_DIR/k8s/chatrix.yaml" --ignore-not-found
kubectl delete -f "$ROOT_DIR/k8s/redis.yaml" --ignore-not-found
kubectl delete -f "$ROOT_DIR/k8s/configmap.yaml" --ignore-not-found
kubectl delete -f "$ROOT_DIR/k8s/namespace.yaml" --ignore-not-found
