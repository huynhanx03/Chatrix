APP_NAME := chatrix
IMAGE ?= ghcr.io/huynhanx03/chatrix:latest

.PHONY: tidy
tidy:
	cd src && go mod tidy

.PHONY: fmt
fmt:
	cd src && gofmt -w $$(find . -type f -name '*.go')

.PHONY: test
test:
	cd src && go test ./...

.PHONY: vet
vet:
	cd src && go vet ./...

.PHONY: run
run:
	cd src && go run ./cmd/server -config config/local.yaml

.PHONY: run-cluster
run-cluster:
	./scripts/local_cluster.sh start

.PHONY: stop-cluster
stop-cluster:
	./scripts/local_cluster.sh stop

.PHONY: cluster-status
cluster-status:
	./scripts/local_cluster.sh status

.PHONY: loadgen-ws
loadgen-ws:
	cd src && go run ./cmd/loadgen -mode ws -clients 1000 -rooms 100 -duration 30s

.PHONY: loadgen-mixed
loadgen-mixed:
	cd src && go run ./cmd/loadgen -mode mixed -clients 1000 -rooms 100 -rps 1000 -duration 60s

.PHONY: loadgen-hot-room
loadgen-hot-room:
	cd src && go run ./cmd/loadgen -mode hot-room -clients 1000 -rooms 100 -rps 1000 -duration 60s -hot-room-ratio 0.9

.PHONY: loadgen-many-rooms
loadgen-many-rooms:
	cd src && go run ./cmd/loadgen -mode many-rooms -clients 1000 -rooms 10000 -rps 1000 -duration 60s

.PHONY: bench-sweep
bench-sweep:
	./scripts/benchmark/sweep.sh

.PHONY: loadtest-step
loadtest-step:
	./scripts/benchmark/loadtest_step_by_step.sh

.PHONY: bench-ab-redis
bench-ab-redis:
	./scripts/benchmark/ab_compare_redis_topology.sh

.PHONY: docker-up
docker-up:
	docker compose up -d

.PHONY: docker-down
docker-down:
	docker compose down

.PHONY: monitor-up
monitor-up:
	docker compose up -d prometheus grafana

.PHONY: monitor-down
monitor-down:
	docker compose stop prometheus grafana

.PHONY: docker-build
docker-build:
	docker build -t $(IMAGE) .

.PHONY: k8s-deploy
k8s-deploy:
	IMAGE=$(IMAGE) ./scripts/k8s/deploy.sh

.PHONY: k8s-delete
k8s-delete:
	./scripts/k8s/delete.sh

.PHONY: k8s-envoy-install
k8s-envoy-install:
	./scripts/k8s/install_envoy_gateway.sh

.PHONY: k8s-envoy-uninstall
k8s-envoy-uninstall:
	./scripts/k8s/uninstall_envoy_gateway.sh
