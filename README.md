# Task Tracker (KBTU, Backend for Highloaded Environment)

A task service in Go built over several assignments: gRPC and REST API (SIS #2), then Kafka,
resilience patterns and Kubernetes (SIS #4). The SIS #2 report is below the SIS #4 section.

## SIS #4: Scale-out and resilience

**Report with measurements: [docs/sis4-report.md](docs/sis4-report.md)** ·
bottleneck analysis: [docs/bottleneck-analysis.md](docs/bottleneck-analysis.md) ·
parameters and reasoning: [docs/sis4-rationale.md](docs/sis4-rationale.md)

### Architecture in Kubernetes

```mermaid
flowchart TB
    k6["k6 (Job in the cluster)"] --> ing["ingress-nginx<br/>REST: HTTP/1.1 · gRPC: HTTP/2 (TLS)"]
    ing --> ts["task-service × 2..10<br/>HPA by CPU"]
    ts --> redis[("Redis<br/>cache + rate limit")]
    ts -- "one transaction: tasks + outbox" --> pg[("PostgreSQL primary")]
    ts -- "reads" --> rep[("PostgreSQL replica")]
    pg -- "streaming replication" --> rep
    pg --> relay["outbox-relay × 2<br/>1 leader (advisory lock)"]
    relay -- "key = user_id, acks=all" --> kafka[("Kafka (KRaft, 1 broker)<br/>task-events: 12 partitions")]
    kafka --> cons["history-consumer × 2<br/>group task-history"]
    cons --> hist[("PostgreSQL: task_history")]
    cons -- "broken message, 3 attempts" --> dlq[("task-events.dlq")]
    prom["Prometheus + Grafana"] -.-> ts & relay & cons
```

### Writing a task and its event

```mermaid
sequenceDiagram
    participant C as Client
    participant S as task-service
    participant P as PostgreSQL
    participant R as outbox-relay (leader)
    participant K as Kafka
    participant H as history-consumer
    C->>S: POST /v1/tasks (Idempotency-Key)
    S->>P: BEGIN; INSERT tasks; INSERT outbox; COMMIT
    S-->>C: 201 Created
    loop every 50 ms
        R->>P: SELECT ... FROM outbox ORDER BY id LIMIT 500
        R->>K: produce batch (acks=all)
        R->>P: DELETE FROM outbox WHERE id = ANY(...)
    end
    K->>H: fetch
    H->>P: INSERT INTO task_history ... ON CONFLICT DO NOTHING; COMMIT
    H->>K: commit offset
```

### Duplicate after a relay crash

```mermaid
sequenceDiagram
    participant R1 as relay (old leader)
    participant R2 as relay (standby)
    participant P as PostgreSQL
    participant K as Kafka
    participant H as history-consumer
    R1->>K: produce batch (events 101..120)
    Note over R1: crashes before DELETE
    R2->>P: pg_try_advisory_lock → true
    R2->>P: SELECT outbox (still 101..120)
    R2->>K: produce the same batch again
    K->>H: events 101..120 twice
    H->>P: ON CONFLICT DO NOTHING
    Note over H: second copy is skipped, consumer_duplicates_total += 20
```

### Temporary error vs broken message in the consumer

```mermaid
sequenceDiagram
    participant K as Kafka
    participant H as history-consumer
    participant P as PostgreSQL
    participant D as task-events.dlq
    K->>H: batch
    H->>P: INSERT ... (database is down)
    P--xH: timeout
    Note over H: temporary: pause partition, backoff up to 30 s,<br/>no DLQ, offset not committed
    H->>P: retry → OK
    H->>K: commit offset
    K->>H: broken protobuf
    Note over H: permanent: 3 attempts
    H->>D: original message + dlq_reason, original_offset, attempts
    H->>K: commit offset, continue
```

### Circuit breaker states

```mermaid
stateDiagram-v2
    [*] --> Closed
    Closed --> Open: Redis ≥ 20 requests in 10 s with ≥ 50% errors; Kafka 5 failed publishes in a row
    Open --> HalfOpen: after 5 s (Redis) / 2 s growing to 30 s (Kafka)
    HalfOpen --> Closed: probe requests succeed
    HalfOpen --> Open: a probe fails
```

### Kafka outage (E4)

```mermaid
flowchart LR
    subgraph works["keeps working"]
        api["API: create / update / delete<br/>(commit to PostgreSQL)"]
        ob["outbox grows<br/>(~180 rows/s at 1,000 RPS)"]
    end
    subgraph waits["waits"]
        relay["relay: publish fails,<br/>batch stays in outbox"]
        cons["consumer: nothing to read"]
    end
    api --> ob --> relay
    relay -- "Kafka is back" --> drain["backlog published,<br/>lag 36,625 → 0 in ~30 s"]
    drain --> verify["verify-events: OK"]
```

### Quick start in Kubernetes

```bash
make cluster-up     # kind (1 control plane + 2 workers), ingress-nginx, metrics-server, kube-prometheus-stack
make images         # build the app image and load it into kind
make deploy         # Helm: infra (PostgreSQL primary + replica, Redis, Kafka, topics) + task-tracker
make seed           # Job: 1,000,000 users × 10 tasks

export JWT_SECRET=change-me-dev-secret
TOKEN=$(go run ./cmd/devtoken -user 42)
curl -s "http://localhost/v1/tasks?sort=priority&limit=5" -H "Authorization: Bearer $TOKEN"
grpcurl -insecure -H "authorization: Bearer $TOKEN" localhost:443 list

make grafana        # Grafana at http://localhost:3000 (admin/admin), dashboard "Task Tracker (SIS #4)"
./scripts/experiments/run-all.sh                 # E1, E2, E4, E8, E9 one after another
go run ./cmd/verify-events -since <RFC3339>      # check events after a run
make cluster-down
```

Integration tests use testcontainers with PostgreSQL, Redis and Redpanda (a Kafka-compatible broker
that starts faster than Kafka): `go test -race ./...`.

### What is mocked

| Component | Status | In production |
| --- | --- | --- |
| Auth service | MOCK: `cmd/devtoken`, k6 signs JWTs itself | separate auth service with password login |
| API Gateway | MOCK: clients go to ingress-nginx | gateway with TLS, auth, rate limits |
| Kafka | 1 broker, RF=1 | 3 brokers, RF=3, `min.insync.replicas=2` |
| Kafka retention | 6 h and 256 MB per partition (laptop disk) | 7 days |
| PostgreSQL | primary + 1 streaming replica, no automatic failover | HA with failover |
| Redis | one instance | Sentinel or a cluster |
| `task_history` | in the same database as `tasks` | separate database |
| TLS for gRPC | default self-signed certificate of ingress-nginx | cert-manager |
| metrics-server | `--kubelet-insecure-tls` (kind only) | proper kubelet certificates |

In the code, mocks are marked with `// MOCK:`.

---

# SIS #2 Report: Task Tracker — Protocol Implementation and Load Testing

**Course:** Backend for Highloaded Environment (KBTU)
**Topic:** T3 — Task Tracker
**Language:** Go (agreed with the instructor instead of Java)

## 1. Introduction

In SIS #1 I designed a Task Tracker API. A user can create, update and delete their own tasks, a task
has a status (`planned`, `in_progress`, `completed`), and the list of tasks can be sorted by priority
or by creation date. The non-functional requirements from the board were:

| ID | Requirement | Target |
|---|---|---|
| NFR-1 | Peak load | 2,000 RPS |
| NFR-2 | Read / write ratio | 80% / 20%, most writes are task creation |
| NFR-3 | Users | 1,000,000 |
| NFR-4 | Latency | p99 < 100 ms |
| NFR-5 | Availability | 99.9% (error rate < 0.1%) |
| NFR-6 | Consistency | eventual consistency for replicas, read-your-writes for the author |
| NFR-7 | Scaling | horizontal scaling of the service, primary/replica database |

The goal of SIS #2 was to implement this service using the protocol I chose in SIS #1, add
idempotency, timeouts and retries, and then measure how the system behaves compared to a REST/JSON
baseline. In this report I describe what I built, how I tested it, what results I got and what
problems I ran into along the way.

## 2. Protocol choice

I chose **gRPC over HTTP/2 with Protocol Buffers** for the internal API of the task service, and kept
**REST/JSON** for browser clients and as the baseline. My main reasons were:

- **Latency budget.** With p99 < 100 ms there is not much room. Protobuf messages are smaller than
  JSON because field names are not sent, and HTTP/2 multiplexes many calls over one connection.
- **Deadlines are part of the protocol.** The client sends `grpc-timeout`, and the server gets it in
  the request context. I pass the same context to Redis and PostgreSQL, so the server does not start
  work the client will not wait for.
- **Retries can be configured declaratively** in the service config instead of writing loops by hand.
- **Strict contract.** The `.proto` file generates both the client and the server code.

I did not choose WebSocket, because there is no real-time push in the requirements: every operation
is a simple request and response.

The trade-offs are that gRPC does not work directly from a browser, binary traffic is harder to debug
(I enabled gRPC reflection so `grpcurl` works), and HTTP/2 connections are long-lived, so they need an
L7 load balancer. I used nginx with `grpc_pass`, which balances every call instead of every connection.

## 3. Architecture

```mermaid
flowchart LR
    client["Client / k6"] --> nginx["nginx (L7)"]
    nginx --> ts["task-service x3<br/>REST :8080, gRPC :9090"]
    ts --> redis[("Redis<br/>read-through cache")]
    ts -- writes --> pg[("PostgreSQL primary")]
    ts -- reads --> rep[("PostgreSQL replica")]
    pg -- "streaming replication" --> rep
```

Both REST and gRPC handlers call the same service layer, so the only difference between them is the
transport and the data format. This was important to me because otherwise a comparison between them
would not be fair.

Some parts are mocked, as allowed by the assignment:

- **Auth service:** there is no registration and no passwords. A small tool (`cmd/devtoken`) prints a
  JWT, and k6 signs tokens itself with the same secret, because generating one million tokens in
  advance would not be practical.
- **API Gateway:** clients go straight to nginx.

The **read replica is real.** The spec allowed me to mock it, but I decided to set up actual streaming
replication (`pg_basebackup` + hot standby). This way read-your-writes is tested against real
replication lag and not against one database pretending to be two.

## 4. Implementation

### 4.1 Idempotency

| Operation | How it is made safe to repeat |
|---|---|
| CreateTask | The client sends a UUID `Idempotency-Key`. The insert uses `ON CONFLICT (user_id, client_request_id) DO NOTHING`. If nothing was inserted, the service reads the existing task and compares a SHA-256 hash of the request body: same body returns the same task (REST answers 200 instead of 201), a different body is rejected with 422. |
| UpdateTask | Optimistic locking: `WHERE ... AND version = $3`. Repeating an update that was already applied returns 412, so this method is never retried automatically. |
| DeleteTask | Soft delete. Deleting an already deleted task still returns success. |

I relied on the unique index instead of a "SELECT first, then INSERT" check, because two retries
running at the same time could both see "no row" and insert two tasks.

### 4.2 Timeouts

I built the time budget backwards from the 100 ms SLO:

| Link | Timeout |
|---|---|
| Client → service | 100 ms per call |
| REST server deadline | 100 ms (`context.WithTimeout`), because HTTP/1.1 has no standard way to send a client deadline |
| Service → Redis | 20 ms, but never more than what is left of the request deadline |
| Service → PostgreSQL | the request context plus `statement_timeout = 80 ms` as a safety net |

If the deadline has already passed, the repository does not even send the query to the database.
If Redis does not answer in time, it counts as a cache miss and the request goes to the database
instead of failing.

### 4.3 Retries

The gRPC client uses this policy: 3 attempts, backoff from 20 ms to 200 ms with jitter, and retries
only on `UNAVAILABLE`. I do not retry `DEADLINE_EXCEEDED`, because the time is already spent and a
new attempt would only add load. The REST client in the benchmark tool follows the same rules by
hand. To test all this I added fault injection, controlled by environment variables: a share of
requests returns `UNAVAILABLE`, a "response lost after commit" mode for CreateTask, and an
artificial delay.

### 4.4 Cache

Reads go through a read-through cache in Redis. Each user has a version key `u:{uid}:ver`, and every
cached value contains that version in its key. After a write I only run `INCR` on the version, so all
of that user's cached lists become unreachable at once. I do not have to find and delete them one by
one. After a write I also set a 5-second read-your-writes flag, and while it exists this user's cache
misses are read from the primary instead of the replica. Other details: TTL of 10 minutes with ±15%
jitter, and `singleflight` against cache stampede.

### 4.5 Tests

I wrote integration tests with testcontainers (real PostgreSQL and Redis). They cover:

- idempotent create;
- the same key with a different body;
- a lost response after commit followed by a retry, which must leave exactly one row in the database;
- stale version on update;
- deleting twice;
- retry on `UNAVAILABLE`, where the test checks the number of attempts;
- deadline exceeded without touching the database;
- cache hit and miss;
- isolation between users;
- read-your-writes against a replica that never receives the data.

All of them pass with `go test -race ./...`.

## 5. Test setup

- **Machine:** AMD Ryzen 5 4600H (6 cores / 12 threads), 19.4 GB RAM, Windows 11, Docker Desktop
  (WSL2 VM with 12 CPUs and 9.4 GB).
- **Data:** 1,000,000 users × 10 tasks = 10,000,000 rows, 4.27 GB with indexes. I loaded it with
  `COPY` and built the indexes after the load. Task ids are deterministic, so k6 knows which ids
  belong to which user.
- **Load model:** 56% list, 24% get, 16% create, 3% update, 1% delete. Every request picks a random
  user from the whole range of one million, which is the worst case for the cache.
- **Executor:** I used k6 with **arrival-rate** executors, not a fixed number of virtual users. With a
  fixed number of VUs, a slow server would automatically reduce the request rate and hide the problem
  (coordinated omission).
- **Thresholds:** they match the NFR table exactly and are evaluated only on the 10-minute steady phase.

The k6 generator runs on the same machine as the whole stack, which turned out to be important
(see Section 7).

## 6. Results

### 6.1 Main load test (2,000 RPS, 10 minutes)

| NFR | Target | REST (`load.js`) | gRPC (`grpc-load.js`) | Met? |
|---|---|---|---|---|
| NFR-1 | ≥ 1,960 RPS | 1,907 RPS | 1,844 RPS | no |
| NFR-2 | 80% / 20% | 80.0% reads, 80.0% of writes are creates | 79.9% reads, 80.0% creates | yes |
| NFR-3 | 1,000,000 users | 1,000,000 | 1,000,000 | yes |
| NFR-4 | p99 < 100 ms | 464 ms | 943 ms | no |
| NFR-5 | errors < 0.1% | 19.1% | 0.26% | no |
| NFR-6 | read-your-writes | integration test passes | — | yes |
| NFR-7 | N instances, primary/replica | 3 instances behind nginx, streaming replica | — | yes |

At first I was surprised that gRPC had about 70 times fewer errors but double the p99. Then I realized
it comes from how deadlines work in each case. For REST the server cuts every request at 100 ms and
returns 504, so slow requests show up as errors. For gRPC the deadline comes from the client, and
k6 used 2 seconds, so slow requests just waited in the queue and succeeded late. It is the same
overload, it only looks different.

### 6.2 Stress test: finding the breaking point

| RPS | 500 | 1,000 | 2,000 | 3,000 | 4,000 | 6,000 |
|---|---:|---:|---:|---:|---:|---:|
| p50, ms | 3.1 | 3.1 | 6.1 | 52.0 | 98.0 | 110.1 |
| p99, ms | 12.5 | 18.8 | 145 | 386 | 456 | 1,008 |
| errors | 0% | 0% | 0.45% | 13.1% | 24.8% | 28.7% |

The system meets the SLO up to **1,000 RPS** and breaks between 1,000 and 2,000 RPS. I recorded
`docker stats` every 5 seconds during the stress test:

| RPS | k6 | nginx | 3 × task-service | primary | replica | Redis | total |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 130% | 47% | 192% | 28% | 56% | 36% | 489% |
| 2,000 | 262% | 84% | 287% | 57% | 90% | 50% | 830% |
| 3,000 | 375% | 81% | 299% | 124% | 84% | 49% | 1,012% |

At 3,000 RPS and above, the total CPU stops at about 1,000% out of 1,200%, which is basically what
6 cores with hyper-threading can give. The biggest single consumer is **k6 itself**, with up to
3.75 cores. So the load generator competes with the system it is testing.

### 6.3 Spike test

| Phase | p99 | errors |
|---|---:|---:|
| Before (500 RPS) | 30 ms | 0% |
| Spike (4,000 RPS for 1 minute) | 347 ms | 5.2% |
| First 40 s after going back to 500 RPS | 364 ms | 9.5% |
| From 40 s to 3 min after | 11 ms | 0% |

The system recovered in at most 40 seconds after the spike. During that time it was still working
through the queue that built up during the spike. After that, latency was even lower than before the
spike, because the cache had warmed up.

### 6.4 Database queries (EXPLAIN ANALYZE)

I put every SQL query of the service into constants in one file and ran `EXPLAIN (ANALYZE, BUFFERS)`
on each of them, using the generic plan, because that is what the driver gets with prepared
statements.

| Query | Plan | Time |
|---|---|---:|
| Get task | Index Scan on primary key | 0.22 ms |
| List, first page | Index Scan on `(user_id, priority DESC, id DESC)`, no Sort node | 0.20 ms |
| List, next page (keyset) | the cursor condition is in `Index Cond` | 0.26 ms |
| OFFSET version, for comparison | reads 9 rows to return 3 | 0.67 ms |
| Create | Insert with `Conflict Arbiter Indexes: uq_tasks_idem` | 161 ms cold* |
| Create, repeated key | `Conflicting Tuples: 1`, nothing inserted | 0.16 ms |
| Update | Index Scan on primary key, version checked in `WHERE` | 38 ms cold* |
| Update, stale version | 0 rows, no WAL written | 0.11 ms |

\* "Cold" means the index pages were not in memory yet. On the first insert PostgreSQL had to read
27 pages and write 4 full-page images (32 KB of WAL) for a single task. The reason is that two of the
four indexes use random keys (`user_id` and a UUIDv4 idempotency key), so every insert lands on a
random page. Using UUIDv7 (time-ordered) for the idempotency key would make inserts go to the end of
the index instead.

From these plans I concluded that the queries themselves are **not** the bottleneck. Every query uses
an index, the lists come out already sorted, and keyset pagination costs the same on every page.

## 7. Problems I ran into

This part took most of the time, and I think it is the most useful part of the work.

**1. The hard drive.** My first runs failed with 94–99% errors already at 100 RPS. With
`EXPLAIN (ANALYZE, BUFFERS)` I saw that 3 page reads from disk took 229 ms. Docker's disk image was
on a 5400 rpm laptop HDD. I increased `shared_buffers` and preloaded the whole working set with
`pg_prewarm`, and that fixed the reads. Writes still failed, though, and `pg_test_fsync` showed why:
one `fdatasync` took **96 ms**, which is almost the entire budget for a single commit.

As an experiment I tried `synchronous_commit=off`, and latency dropped. That proved the problem was
the disk. I did not keep this setting, because it means a task the client already received a
201 for can be lost if the database crashes. For the final runs I moved Docker's disk to the NVMe SSD,
where fsync takes 4.5 ms.

**2. A bug in how the driver handled deadlines.** Even on the SSD the first run had 66% errors, and
PostgreSQL was using almost 3 CPU cores for queries that take 0.2 ms. In `pg_stat_database` I found
**46,280 sessions** in one run, while the pool allows at most 20 connections per instance. It turned
out that pgx by default **closes the connection** when a query is cancelled by a context deadline.
Every new connection costs a process fork plus SCRAM authentication, so under load it became a
spiral: timeouts caused reconnects, reconnects used CPU, and that caused more timeouts.

I switched pgx to `CancelRequestContextWatcherHandler`, which asks the server to cancel the query and
keeps the connection in the pool. I also wrote a regression test that fails without the fix. After
this the error rate went from 65.9% to 19.1%, and the replica had only 828 sessions in a whole run.

**3. Stale cache after a retry.** While testing by hand I created a task, the first request got 504,
the retry returned 200, but the task list was still empty. The first attempt had committed the task
but timed out before invalidating the cache, and the retry went through the "already exists" path,
which did not invalidate the cache. I fixed it so that the cache is invalidated on every successful
create, and I added a test for exactly this case.

**4. Smaller things.**
- Docker gives `/dev/shm` only 64 MB, which made `VACUUM` with parallel workers fail.
- Fresh connection pools made the first requests after startup time out, so I made the pool open
  connections in advance.

## 8. What was not done

- I did not reach 2,000 RPS with p99 < 100 ms on this machine. The maximum that meets all SLOs is
  1,000 RPS.
- I did not run the gRPC vs REST benchmark (`cmd/bench`: latency percentiles and payload size,
  protobuf vs JSON vs JSON+gzip). The tool is implemented and can be run with `./bench/run-all.sh`,
  but I focused on the database load tests.
- I did not profile the Go service with pprof, so I cannot say exactly which functions use the
  CPU inside the service.

## 9. Conclusion

I implemented the Task Tracker with gRPC as the internal protocol and REST as the baseline, with
idempotent creates, optimistic locking, deadlines that propagate down to Redis and PostgreSQL, and
client-side retries only for operations that are safe to repeat. All of these mechanisms are covered
by integration tests, and horizontal scaling and a real primary/replica setup work in docker-compose.

The load tests showed that the system meets the SLO up to 1,000 RPS on a single 6-core laptop, where
the load generator runs next to three service instances and two databases. The database queries are
fast and use indexes correctly, so the limit at 2,000 RPS is the CPU of the machine and not the code.
The biggest improvements came from three things: keeping the working set in memory, fixing how pgx
handles cancelled queries, and moving off the HDD.

The main thing I learned is that the most serious problems were not where I expected them. The
queries were fine. The issues were in the disk, in a driver default and in a retry corner case, and
I only found them because I measured instead of guessing. To reach the full 2,000 RPS, the next step
would be to run k6 on a separate machine or give the stack more CPU cores. After that I would profile
the service with pprof and try UUIDv7 for the idempotency keys.
