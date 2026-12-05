# SIS #4 Report: Scale-out and Resilience

**Course:** Backend for Highloaded Environment (KBTU) · **Project:** Task Tracker in Go

## 1. What I did

In SIS #4 I extended the Task Tracker from SIS #2 with asynchronous processing through Kafka,
resilience patterns, and a deployment to Kubernetes with horizontal pod autoscaling. Then I ran
load and failure experiments and did a bottleneck analysis.

The main parts:

- **Transactional outbox.** Every real change of a task (create, update, delete) writes an event to
  the `outbox` table in the same transaction. Retries with the same `Idempotency-Key`, a repeated
  DELETE and an update rejected with 412 do not create events.
- **outbox-relay.** Two instances; one becomes the leader through `pg_try_advisory_lock` and publishes
  the outbox to Kafka in `id` order, the other waits as a hot standby.
- **history-consumer.** Writes every event to the partitioned `task_history` table with
  `ON CONFLICT DO NOTHING`, so duplicates are skipped. Temporary errors pause the partition and retry;
  broken messages go to a dead letter topic after 3 attempts.
- **`verify-events`.** Checks after each experiment that every changed task has all its versions in
  `task_history`, without gaps and duplicates.
- **Resilience.** Circuit breakers for Redis and Kafka, a per-user rate limiter in Redis that falls
  back to a local limit, a bulkhead (in-flight limits per pod), readiness that only depends on
  PostgreSQL, and graceful shutdown.
- **Kubernetes.** kind with 3 nodes, my own Helm charts for PostgreSQL (primary + streaming
  replica), Redis and Kafka (KRaft, one broker), the application chart with HPA, PDBs and ingress
  for REST and gRPC, Prometheus + Grafana with a dashboard, and k6 running inside the cluster.

The architecture diagrams are in the [README](../README.md#sis-4-scale-out-and-resilience). The
reasoning behind every number is in [sis4-rationale.md](sis4-rationale.md).

## 2. Requirements: target → result

| ID | Requirement | Target | Result | Met? |
| --- | --- | --- | --- | --- |
| NFR-1 | Peak load | 2,000 RPS (≥ 1,960) | REST 1,955 RPS, gRPC 1,719 RPS (E1) | no |
| NFR-2 | Read / write mix | 80% / 20% | 80.0% reads (E1) | yes |
| NFR-3 | Users | 1,000,000 | 1,000,000 × 10 tasks, seeded by a Job in the cluster | yes |
| NFR-4 | API latency | p99 < 100 ms | REST 369 ms, gRPC 480 ms at 2,000 RPS (E1); 14.8 ms at 500 RPS (E2) | no |
| NFR-5 | API availability | errors < 0.1% | REST 75.6%, gRPC 3.5% at 2,000 RPS (E1); 0.001% at 500 RPS (E2) | no |
| NFR-6 | Read-your-writes | author sees own write | integration test `TestReadYourWrites` passes | yes |
| NFR-7 | Horizontal scaling | HPA in Kubernetes | HPA scaled 2 → 4 pods within ~1 min (E2); ingress spreads requests evenly (~305 RPS per pod in E1) | yes |
| NFR-8 | Event latency | commit → consumer, p99 < 5 s at NFR-1 | p99 per 30 s window: median 0.54 s, max 4.56 s (E1) | yes |
| NFR-9 | Kafka outage | API keeps NFR-4/5; backlog delivered ≤ 60 s | backlog of 36,625 events delivered within ~60 s after Kafka came back; API latency did not change during the outage, but NFR-4/5 were not met at 1,000 RPS for reasons not related to Kafka (E4) | partly |
| NFR-10 | Redis outage | API keeps NFR-5 | when the Redis breaker was open (E1, E2) all reads went to the primary and 75–80% of requests failed | no |
| NFR-11 | Autoscaling | p99 < 100 ms again ≤ 2 min after reaching 2,000 RPS | HPA reacted in ~1 min, but p99 never went below 100 ms at 2,000 RPS (E2) | no |
| NFR-12 | No lost events | all versions, no gaps or duplicates | `verify-events` = OK after every experiment (E0, E1, E2, E4, E8, E9) | yes |

The failed latency and availability targets have one cause: the laptop runs out of CPU before the
system reaches 2,000 RPS. Section 5 and [bottleneck-analysis.md](bottleneck-analysis.md) show the
evidence.

## 3. Calculations and parameters

| Value | Calculation | Result |
| --- | --- | --- |
| Events at peak | 20% writes × 2,000 RPS | 400 events/s |
| Event size | protobuf envelope ~80 B + task snapshot ≤ ~364 B | ≤ ~450 B, ~2× smaller with lz4 |
| Kafka stream at peak | 400 × 450 B | ~180 KB/s |
| Partitions of `task-events` | ceiling for consumer parallelism, 6× headroom over 2 consumers | 12 |
| Outbox backlog after 5 min without Kafka | 400/s × 300 s | 120,000 rows |
| Relay throughput with backlog | batches of 500 every ~10–50 ms | ≥ 10,000 events/s → ~12 s for 120,000 |
| Capacity of one pod (E0) | ~2 ms CPU per request; saturates at 600 RPS on 1 CPU | 300 RPS at 60% of the CPU request |
| HPA max replicas | ceil(2,000 × 1.5 / 300) | 10 (min 2, target 60%) |
| Bulkhead per pod | Little's law: 600 RPS × 0.039 s ≈ 23 in flight, × 3, split 80/20 | 60 reads / 20 writes |
| Connections to the primary | 10 pods × 20 + relay 4 + consumer 8 + 5 service | 217 ≤ 300 − 20 reserve |

All parameters with the reasoning for each of them are in [sis4-rationale.md](sis4-rationale.md).

## 4. Experiments

Every experiment is one script in `scripts/experiments/`; the results are in `results/sis4/<name>/`:
k6 summary (`.md`, `.json`, HTML report), Prometheus data as CSV, an overview graph
(`overview.png`), the cluster state before and after, and the output of `verify-events`.

### E0 — capacity of one pod

`./scripts/experiments/e0-capacity.sh` — one pod without HPA, load from 100 to 1,200 RPS.

The pod handled up to **600 RPS** with p99 39 ms and used ~2 ms of CPU per request; at 800 RPS it hit
its 1-core limit and p99 jumped to 394 ms. These numbers gave the HPA and bulkhead settings.
`verify-events`: OK (24,753 tasks).

### E1 — target load

`./scripts/experiments/e1-load.sh` — `load.js` (REST) and `grpc-load.js`: 2 min ramp, 10 min at
2,000 RPS, 1 min down.

| | REST | gRPC |
| --- | ---: | ---: |
| Actual RPS | 1,955 | 1,719 |
| p99 | 369 ms | 480 ms |
| Errors | 75.6% | 3.5% |

The targets were not reached. Most REST errors are 504 from the 100 ms server deadline; gRPC has
fewer errors because k6 gives gRPC calls a 2 s deadline, so requests wait longer instead of failing.
Events were fine: event latency p99 stayed under 5 s and `verify-events` was OK for 195,571 tasks.

### E2 — autoscaling

`./scripts/experiments/e2-autoscale.sh` — 500 RPS 3 min → 2,000 RPS 10 min → 3,000 RPS 5 min → 500 RPS.

| Phase (server-side metrics) | Pods | p99 | 5xx per second |
| --- | ---: | ---: | ---: |
| 500 RPS | 2 | ~20 ms | 0 |
| 2,000 RPS | 2 → 4 | ~420 ms | ~1,300–1,500 |
| 3,000 RPS | 4 | ~390 ms | ~2,000–2,200 |
| back to 500 RPS | 4 | ~22 ms | 0 |

The HPA added two pods within about a minute, but then CPU stayed at 51–59% (below the 60% target)
because the pods were waiting for PostgreSQL. After the load went back to 500 RPS, the system was
healthy again within a minute. `verify-events`: OK (35,773 tasks).

### E4 — Kafka outage

`./scripts/experiments/e4-kafka-down.sh` — 1,000 RPS for 10 min; Kafka scaled to 0 at minute 2 and
back to 1 at minute 5.

- During the outage the API did not notice Kafka: p99 was 24–58 ms and there was no extra error rate.
- Events were kept in the outbox. When Kafka came back, the relay published ~1,350 events/s, the
  consumer lag went up to 36,625 and was back near zero within ~30 s; everything was delivered in
  about one minute after the restart.
- The relay republished one batch after the restart: the consumer skipped 10 duplicates. This is the
  expected at-least-once behaviour.
- Over the whole run the API had 1.8% errors and p99 207 ms. These were short bursts that also
  happened before and after the outage, caused by Redis timeouts on a busy machine (see section 5).
- I found that the relay was blocked in one publish call during the outage, so its breaker never
  opened; the fix is described in the bottleneck analysis (2.3).
- `verify-events`: OK (93,020 tasks).

### E8 — poison message

`./scripts/experiments/e8-poison.sh` — 500 RPS; `cmd/kafka-poison` writes 3 broken messages to `task-events`.

All 3 messages were in `task-events.dlq` about 0.4 s later with the headers `dlq_reason`,
`original_topic`, `original_partition`, `original_offset`, `attempts: 3` and `failed_at`. The consumer
kept working and the lag did not grow. `verify-events`: OK (18,962 tasks).

### E9 — relay leader failover

`./scripts/experiments/e9-relay-failover.sh` — 1,000 RPS; the leader relay pod is deleted at minute 2.

The leader was deleted at 07:20:15 UTC and the standby logged `relay: became leader` at 07:20:18,
so the failover took about **3.4 s**. No duplicates this time: the old leader finished and deleted its
batch during graceful shutdown. `verify-events`: OK (54,957 tasks).

## 5. Bottleneck analysis (summary)

Full version: [bottleneck-analysis.md](bottleneck-analysis.md).

- One request costs ~2 ms of CPU in the service, so 2,000 RPS needs ~4 cores for the service alone.
  Together with k6 (~2 cores), ingress (~1), PostgreSQL (1.5–3) and monitoring this is more than the
  laptop's 6 physical cores. At 2,000 RPS the nodes were 87.5% busy.
- On a CPU-saturated machine Redis calls start to exceed their 20 ms timeout. The Redis breaker opens,
  all reads go to the primary, the primary pool queues up, and requests hit the 100 ms deadline.
- The CPU-based HPA does not see this: the pods wait for the database and stay under 60% CPU.
- Fixed along the way: k6 running out of memory, a Redis client pool of only 10 connections per pod,
  and the relay blocking on a dead broker.
- Next bottleneck with more hardware: the PostgreSQL primary (two inserts and an fsync per write, and
  all reads when Redis is unavailable).

## 6. Trade-offs

- **One Kafka broker, RF=1.** Enough for a laptop; in production it would be 3 brokers, RF=3 and
  `min.insync.replicas=2`.
- **One active relay.** Gives strict order per user; one relay can publish ≥ 10,000 events/s, which is
  far above the 400 events/s at peak.
- **No Schema Registry.** One producer and one consumer in the same repository; the schema evolves by
  protobuf rules.
- **No autoscaling of the consumer.** Its ceiling is 12 partitions; scaling by lag would need KEDA.
- **Audit table in the same database.** In production `task_history` would live in a separate
  database so the audit does not compete with the main load.
- **Laptop limits.** k6, the application and all infrastructure share 6 physical cores and 9.4 GB of
  RAM in the Docker VM.

## 7. Test stand

| | |
| --- | --- |
| CPU | AMD Ryzen 5 4600H, 6 cores / 12 threads |
| RAM | 19.4 GB; Docker Desktop VM (WSL2): 12 vCPU, 9.4 GB |
| Disk | NVMe SSD |
| Kubernetes | kind v0.33.0, node image `kindest/node:v1.35.0`, 1 control plane + 2 workers |
| Charts | ingress-nginx 4.15.1, metrics-server 3.14.0, kube-prometheus-stack 94.5.0 |
| Images | postgres:16-alpine, redis:7-alpine, apache/kafka:4.1.1, grafana/k6:2.3.0, app on `gcr.io/distroless/static-debian12:nonroot` |
| Go | 1.26.1; franz-go 1.22.4, pgx 5.11, go-redis 9.23, gobreaker 2.4.0 |
| Data | 1,000,000 users × 10 tasks, 4.27 GB with indexes |
