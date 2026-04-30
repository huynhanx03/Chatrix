#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

IMAGE="${IMAGE:-ghcr.io/huynhanx03/chatrix:latest}"
PUSH="${PUSH:-0}"

echo "Building image: $IMAGE"
docker build -t "$IMAGE" "$ROOT_DIR"
if [[ "$PUSH" == "1" ]]; then
  docker push "$IMAGE"
fi

kubectl apply -f "$ROOT_DIR/k8s/namespace.yaml"
kubectl apply -f "$ROOT_DIR/k8s/configmap.yaml"
kubectl apply -f "$ROOT_DIR/k8s/redis.yaml"
kubectl apply -f "$ROOT_DIR/k8s/chatrix.yaml"
kubectl apply -f "$ROOT_DIR/k8s/pdb.yaml"
kubectl set image deployment/chatrix chatrix="$IMAGE" -n chatrix
kubectl apply -f "$ROOT_DIR/k8s/hpa.yaml"

echo "Waiting for rollout..."
kubectl rollout status deployment/redis -n chatrix
kubectl rollout status deployment/redis-event -n chatrix
kubectl rollout status deployment/chatrix -n chatrix

echo "Done. Verify:"
echo "  kubectl get pods -n chatrix"
echo "  kubectl get hpa -n chatrix"
