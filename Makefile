# Local kind deploy for notification-system.
# Brings up Postgres + Redis + Kafka, then api + worker deployments.
# Quick start: make all && make port-forward → curl http://localhost:8080/health

PROJECT     := notification-system
IMAGE       := notification-system:dev
CLUSTER     ?= sysdesign
NAMESPACE   ?= default
K8S         := k8s
KUBECTL     := kubectl -n $(NAMESPACE)

.PHONY: help cluster build load apply wait status logs port-forward clean teardown all

help: ## Show targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

cluster: ## Create local kind cluster (idempotent)
	@kind get clusters 2>/dev/null | grep -qx $(CLUSTER) || kind create cluster --name $(CLUSTER)

build: ## docker build the app image (used by api and worker)
	docker build -t $(IMAGE) .

load: build ## Load image into kind nodes
	kind load docker-image $(IMAGE) --name $(CLUSTER)

apply: ## Apply manifests in dep order (config → deps → app)
	kubectl apply -f $(K8S)/configmap.yaml
	kubectl apply -f $(K8S)/postgres.yaml
	kubectl apply -f $(K8S)/redis.yaml
	kubectl apply -f $(K8S)/kafka.yaml
	$(KUBECTL) rollout status statefulset/postgres --timeout=300s
	$(KUBECTL) rollout status statefulset/redis --timeout=180s
	$(KUBECTL) rollout status statefulset/kafka --timeout=300s
	kubectl apply -f $(K8S)/service.yaml
	kubectl apply -f $(K8S)/deployment.yaml

wait: ## Wait for api + worker rollouts
	$(KUBECTL) rollout status deployment/$(PROJECT)-api --timeout=180s
	$(KUBECTL) rollout status deployment/$(PROJECT)-worker --timeout=180s

status: ## Show all resources
	$(KUBECTL) get all,pvc

logs: ## Tail api logs (use `make logs-worker` for worker)
	$(KUBECTL) logs deployment/$(PROJECT)-api --tail=200 -f

logs-worker: ## Tail worker logs
	$(KUBECTL) logs deployment/$(PROJECT)-worker --tail=200 -f

port-forward: ## Forward Service to localhost:8080
	$(KUBECTL) port-forward svc/$(PROJECT) 8080:80

clean: ## Delete project resources
	kubectl delete -f $(K8S)/ --ignore-not-found

teardown: ## Destroy the kind cluster
	kind delete cluster --name $(CLUSTER)

all: cluster load apply wait ## End-to-end: cluster + image + apply + wait
