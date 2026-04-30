# K8s Notes

This folder contains deployable manifests for Chatrix:

- `namespace.yaml`: Namespace `chatrix`
- `configmap.yaml`: Runtime config for the app (`/etc/chatrix/config.yaml`)
- `redis.yaml`: Redis data + Redis event Deployments and Services
- `chatrix.yaml`: Chatrix Deployment + Service
- `hpa.yaml`: HorizontalPodAutoscaler
- `pdb.yaml`: PodDisruptionBudget for safer node drains/updates
- `envoy/`: Gateway API resources for Envoy Gateway
  - includes `backendtrafficpolicy.yaml` for consistent-hash load balancing by owner key header
- `monitoring/servicemonitor.yaml`: Optional Prometheus Operator integration
- `monitoring/prometheusrule.yaml`: Optional Prometheus alert rules (Prometheus Operator)

Runtime behavior:
- App pods run with dynamic ownership discovery (`cluster.dynamic=true` in configmap).
- Pod name is used as node id, and pod IP is advertised for forwarding.

Apply manually:

```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/redis.yaml
kubectl apply -f k8s/chatrix.yaml
kubectl apply -f k8s/pdb.yaml
kubectl apply -f k8s/hpa.yaml
```

Or use:
```bash

make k8s-deploy IMAGE=ghcr.io/huynhanx03/chatrix:latest
```
