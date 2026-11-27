.PHONY: gen build test vet fmt up down run-task seed prewarm bench k6-smoke k6-load k6-grpc k6-stress k6-spike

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
seed:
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
