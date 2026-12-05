.PHONY: gen build test vet fmt up down run-task seed-local prewarm bench k6-smoke k6-load k6-grpc k6-stress k6-spike

# Git Bash on Windows rewrites "/scripts/x.js" into a Windows path; keep container paths as is.
export MSYS_NO_PATHCONV := 1

# Values recorded in every k6 report (SPEC §13: machine and run configuration).
MACHINE ?= AMD Ryzen 5 4600H 6C/12T, 19.4 GB RAM, Docker Desktop (WSL2, 12 CPU / 9.4 GB)
TASK_SERVICE_REPLICAS ?= 3
CACHE_ENABLED ?= true
# --service-ports publishes the k6 web dashboard (live charts at http://localhost:5665);
# the HTML report of each run is saved next to the JSON/MD summaries in loadtest/k6/results/.
K6 = docker compose --profile loadtest run --rm --service-ports \
	-e MACHINE="$(MACHINE)" -e TASK_SERVICE_REPLICAS=$(TASK_SERVICE_REPLICAS) -e CACHE_ENABLED=$(CACHE_ENABLED) \
	-e K6_WEB_DASHBOARD_EXPORT=/results/$@-report.html \
	-v "$(CURDIR)/loadtest/k6/results:/results" k6 run

gen:
	protoc -I proto \
		--go_out=gen --go_opt=paths=source_relative \
		--go-grpc_out=gen --go-grpc_opt=paths=source_relative \
		proto/tasktracker/v1/*.proto

build:
	go build ./...

test:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -l -w cmd internal

up:
	TASK_SERVICE_REPLICAS=$(TASK_SERVICE_REPLICAS) CACHE_ENABLED=$(CACHE_ENABLED) docker compose up -d --build

down:
	docker compose down

run-task:
	go run ./cmd/task-service

# 1 000 000 users x 10 tasks (NFR-3), then an empty cache.
seed-local:
	go run ./cmd/seed
	docker compose exec -T redis redis-cli FLUSHALL

bench:
	./bench/run-all.sh

k6-smoke:
	$(K6) /scripts/smoke.js

k6-load:
	$(K6) /scripts/load.js

k6-grpc:
	$(K6) /scripts/grpc-load.js

k6-stress:
	./loadtest/k6/docker-stats.sh loadtest/k6/results/docker-stats-stress.csv & \
	trap "kill $$!" EXIT; $(K6) /scripts/stress.js

k6-spike:
	$(K6) /scripts/spike.js

# Load the working set into shared_buffers before load tests (see deploy/postgres/prewarm.sql
# and tuning-log.md): indexes used by writes on the primary, heap + read indexes on the replica.
prewarm:
	docker compose exec -T postgres psql -U tasks -d tasks -v ON_ERROR_STOP=1 -f - < deploy/postgres/prewarm.sql
	docker compose exec -T postgres psql -U tasks -d tasks -c "SELECT pg_prewarm('uq_tasks_idem'), pg_prewarm('idx_tasks_user_priority'), pg_prewarm('idx_tasks_user_created'), pg_prewarm('tasks_pkey')"
	docker compose exec -T postgres-replica psql -U tasks -d tasks -c "SELECT pg_prewarm('tasks'), pg_prewarm('tasks_pkey'), pg_prewarm('idx_tasks_user_priority'), pg_prewarm('idx_tasks_user_created')"

# Same as k6-stress without starting docker stats (when the caller records them itself).
k6-stress-nostats:
	$(K6) /scripts/stress.js

# ---------- Kubernetes (SIS #4) ----------
KIND_CLUSTER = task-tracker
NS = task-tracker
INGRESS_NGINX_CHART = 4.15.1
METRICS_SERVER_CHART = 3.14.0
KUBE_PROMETHEUS_CHART = 94.5.0

.PHONY: cluster-up cluster-down images deploy seed k6-k8s grafana prometheus

cluster-up:
	kind create cluster --config deploy/kind/cluster.yaml
	helm repo add ingress-nginx https://kubernetes.github.io/ingress-nginx
	helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/
	helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
	helm repo update
	helm upgrade --install ingress-nginx ingress-nginx/ingress-nginx --version $(INGRESS_NGINX_CHART) \
		-n ingress-nginx --create-namespace -f deploy/kind/ingress-nginx-values.yaml --wait --timeout 10m
	helm upgrade --install metrics-server metrics-server/metrics-server --version $(METRICS_SERVER_CHART) \
		-n kube-system --set 'args={--kubelet-insecure-tls}' --wait --timeout 10m
	helm upgrade --install kps prometheus-community/kube-prometheus-stack --version $(KUBE_PROMETHEUS_CHART) \
		-n monitoring --create-namespace -f deploy/kind/kube-prometheus-values.yaml --wait --timeout 15m

cluster-down:
	kind delete cluster --name $(KIND_CLUSTER)

images:
	docker build -t task-tracker:dev .
	kind load docker-image task-tracker:dev --name $(KIND_CLUSTER)

deploy:
	kubectl create namespace $(NS) --dry-run=client -o yaml | kubectl apply -f -
	helm upgrade --install infra deploy/helm/infra -n $(NS) --wait --timeout 15m
	helm upgrade --install task-tracker deploy/helm/task-tracker -n $(NS) --wait --timeout 15m
	kubectl -n monitoring create configmap task-tracker-dashboard \
		--from-file=deploy/grafana/dashboards/task-tracker.json --dry-run=client -o yaml \
		| kubectl label --local -f - grafana_dashboard=1 -o yaml | kubectl apply -f -
	kubectl -n $(NS) exec postgres-primary-0 -- psql -U tasks -d tasks -c 'CREATE EXTENSION IF NOT EXISTS pg_stat_statements'

seed:
	kubectl -n $(NS) delete job seed --ignore-not-found
	kubectl apply -f deploy/k8s/seed.yaml
	kubectl -n $(NS) wait --for=condition=complete job/seed --timeout=60m
	kubectl -n $(NS) logs job/seed | tail -3
	kubectl -n $(NS) exec redis-0 -- redis-cli FLUSHALL

SCENARIO ?= load
k6-k8s:
	./scripts/k6-run.sh $(SCENARIO).js results/sis4/manual-$(SCENARIO)

grafana:
	@echo "Grafana: http://localhost:3000 (admin/admin)"
	kubectl -n monitoring port-forward svc/kps-grafana 3000:80

prometheus:
	kubectl -n monitoring port-forward svc/kps-kube-prometheus-stack-prometheus 9090:9090
