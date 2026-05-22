# Deploy

Portable Docker + Kubernetes artifacts for the notification system. Works on
EKS / GKE / AKS (and local kind / minikube) without cloud-specific resources.

## Stack
- App: Python 3.11 + FastAPI, served by `uvicorn src.api.app:app` on port 8000
- Backing services (in-cluster, official upstream images):
  - Kafka 3.7 in KRaft mode (StatefulSet, headless Service `kafka:9092`)
  - Redis 7.2 (StatefulSet, Service `redis:6379`)
  - Postgres 16 (StatefulSet, Service `postgres:5432`)

NOTE: the current Python code uses in-memory simulations for Kafka/Redis/Postgres
(see `IMPLEMENTATION_PLAN.md`). The K8s manifests provision the real backing
services so the application can be switched over by reading the env vars in
`k8s/configmap.yaml` (`KAFKA_BOOTSTRAP_SERVERS`, `REDIS_HOST`, `POSTGRES_*`).

## Build the image
```bash
docker build -t notification-system:dev .
```
Push to your registry (example): `docker tag notification-system:dev <registry>/notification-system:dev && docker push <registry>/notification-system:dev`,
then update `image:` fields in `k8s/deployment.yaml`.

## Deploy
```bash
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/postgres.yaml
kubectl apply -f k8s/redis.yaml
kubectl apply -f k8s/kafka.yaml
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/service.yaml
```

Wait for everything to be ready:
```bash
kubectl rollout status deploy/notification-system-api
kubectl rollout status statefulset/postgres
kubectl rollout status statefulset/redis
kubectl rollout status statefulset/kafka
```

## Smoke test
```bash
kubectl port-forward svc/notification-system 8000:80
curl -fsS http://127.0.0.1:8000/health
```

## Layout
- `Dockerfile` — non-root (uid 10001), slim base, healthcheck on `/health`
- `.dockerignore` — excludes venv, tests, caches, docs, k8s/
- `k8s/configmap.yaml` — app env + demo Secret (replace in prod)
- `k8s/deployment.yaml` — API Deployment + scaffold worker Deployment (replicas=0)
- `k8s/service.yaml` — ClusterIP for the API
- `k8s/{kafka,redis,postgres}.yaml` — backing StatefulSets + Services

## Notes
- No Ingress is bundled; expose via your cluster's Ingress controller or
  flip the Service to `LoadBalancer` per cloud.
- StatefulSets use `volumeClaimTemplates` and rely on the cluster's default
  StorageClass — works on EKS (gp3), GKE (pd-balanced), AKS (managed-csi).
- Replace the demo Postgres password in `configmap.yaml` (Secret) with a
  cluster-managed secret before any non-dev use.
