# Bottleneck analysis (SIS #4)

I followed the method from the SIS #4 spec: USE for resources (utilization, saturation, errors),
RED for services (rate, errors, duration), then a table "hypothesis → evidence → change →
before/after". All numbers below come from Prometheus exports (`results/sis4/*/metrics/*.csv`,
collected with `scripts/collect-metrics.sh`), k6 summaries (`results/sis4/*/k6*/`), `kubectl top`,
pod logs and PostgreSQL/Redis statistics. Runs that I stopped or that had a broken load generator
are kept in `results/sis4/aborted/` as evidence.

## 1. What I measured first: capacity of one pod (E0)

One task-service pod, HPA off, CPU limit 1 core, load in steps of one minute:

| Target RPS | CPU of the pod | CPU per request | p99 |
| ---: | ---: | ---: | ---: |
| 100 | 0.22 cores | 2.2 ms | 15 ms |
| 300 | 0.61 cores | 2.0 ms | 21 ms |
| 500 | 0.94 cores | 1.9 ms | 24 ms |
| 600 | 1.00 core | 1.7 ms | 39 ms |
| 800 | throttled | — | 394 ms |

So one request costs about 2 ms of CPU in the service, and one pod saturates at about 600 RPS.
For 2,000 RPS the service alone needs about 4 cores.

## 2. Problems I found and fixed

### 2.1 The load generator ran out of memory (k6 OOM)

- **Observation.** In the first E1 run the k6 pod was `OOMKilled` (limit 2 GiB) in both the REST
  and the gRPC part, so there were no summaries.
- **Cause.** Every virtual user kept a cache of 20,000 JWTs and a pool of 1,000 own tasks. When the
  service slows down, the arrival-rate executor starts up to `maxVUs` users, and memory grows with them.
- **Change.** 256 tokens and 100 tasks per VU (with users picked uniformly from 1,000,000 the token
  cache almost never hits anyway), `MAX_VUS` 1,500 → 500, k6 memory limit 2.5 GiB. Now a lack of VUs
  shows up as `dropped_iterations` instead of killing the generator.
- **Result.** No more OOM in later runs.

### 2.2 Redis client pool was only 10 connections per pod

- **Observation.** The task-service logs had ~20,000 `read user cache state: context deadline
  exceeded` errors per run. Redis itself was healthy (~2,000 ops/s, 0.2 cores, no rejected connections).
- **Hypothesis.** go-redis uses `10 × GOMAXPROCS` connections by default. With a 1-core limit Go sets
  `GOMAXPROCS=1`, so each pod had 10 Redis connections for 3–4 Redis calls per request.
- **Change.** `REDIS_POOL_SIZE=50` with 10 idle connections kept warm; pgx pools 10 → 20 per pod (the
  connection inequality still holds: 10 × 20 + 17 = 217 ≤ 280).
- **Result.** It did not fix the errors (E1 before: 81% errors, after: 75–81%). The pool was not the
  real cause — see 2.4. I kept the change because 10 connections is clearly too small.

### 2.3 Relay hung inside `ProduceSync` while Kafka was down

- **Observation.** In E4 (Kafka scaled to 0 for 3 minutes) the Kafka circuit breaker of the relay never
  opened, and the `outbox_rows` gauge froze. The relay was blocked in one publish call for the whole
  outage.
- **Cause.** I checked the franz-go source: with the idempotent producer, records that were already
  sent in a request to the broker cannot be cancelled by the context, and `RecordDeliveryTimeout` is
  not applied to them. The broker died with such records in flight.
- **Change.** `kgo.AllowIdempotentProduceCancellation()` in `internal/kafka/client.go`. This gives up
  the broker-side duplicate check, but duplicates are already handled by the idempotent consumer.
- **Note.** Delivery after the outage was still correct (see E4 below), only the breaker metric and
  the backlog gauge were wrong during the outage.

### 2.4 The real bottleneck: CPU of the laptop

After the two fixes above, E1 at 2,000 RPS still failed. The USE view at that moment:

| Signal | Value |
| --- | --- |
| Node CPU busy (all 3 kind nodes are the same VM) | **87.5% of 12 logical CPUs** |
| CPU: PostgreSQL primary / k6 / ingress-nginx / 4 task-service pods | 2.9 / 1.7 / 1.0 / ~2.2 cores |
| Redis `SLOWLOG` | MGET 10.7 ms, SET 14.9 ms, EVALSHA 10.5 ms (normal: 6–112 µs) |
| `circuit_breaker_state{name="redis"}` | 2 (open) |
| Primary pool waits | ~200 per second, ~20 s of waiting per second |
| PostgreSQL mean time for the list query on primary | 6.9 ms (`pg_stat_statements`), `DataFileRead` waits |
| HTTP responses | ~75–80% are 504 (server deadline 100 ms) |

This is a chain:

1. The machine is CPU-saturated, so every process gets scheduled late. Redis is not throttled but
   still pauses for 10–15 ms, and with the network and queueing the client timeout of 20 ms fires.
2. Enough Redis calls fail that the breaker opens. By design (we cannot read the read-your-writes
   flag), all reads then go to the primary.
3. The primary has `shared_buffers` of 768 MB for 4.3 GB of data, so most reads hit the disk
   (~7 ms per query), and its CPU limit is throttled 40% of the time.
4. Requests wait for primary connections, hit the 100 ms deadline and return 504.

The same chain happens on a smaller scale at 1,000 RPS (E4, E9): the node is ~80% busy, 50–160 Redis
calls per second time out, the breaker stays closed (less than 50% errors), but each failed Redis
read still goes to the primary, and the primary pool waits produce short bursts of 5xx.

**Why I am sure this is the laptop and not the code:**
- E0 shows the service needs ~2 ms of CPU per request and one pod handles 600 RPS with p99 39 ms.
- At 500 RPS in E2 the whole system works with p99 ~20 ms and no errors.
- The CPU budget for 2,000 RPS does not fit: service ~4 cores + k6 ~2 + ingress ~1 + PostgreSQL
  1.5–3 + Prometheus and the control plane, on **6 physical cores** (12 threads).
- In SIS #2 (without Kubernetes) the same laptop also stopped at 1,000–1,500 RPS.

## 3. Autoscaling cannot fix this

In E2 the HPA scaled from 2 to 4 pods within about one minute after the jump to 2,000 RPS, and then
stopped. The pods were at 51–59% CPU, just below the 60% target, because they were mostly waiting
for PostgreSQL, not computing. A CPU-based HPA does not see this kind of bottleneck. And even if it
had added more pods, they would share the same 6 cores with everything else.

## 4. What is limited by the laptop and how to tell

- k6, ingress, the service, both databases, Kafka and Prometheus share 6 physical cores. The three
  kind "nodes" are containers in one VM, so there is no real CPU isolation between them.
- How to tell from the metrics: if the service pods are below their CPU limit, not throttled, and
  latency still grows, the problem is a queue somewhere else (pools, Redis, PostgreSQL). If the total
  node CPU is close to 100%, it is the machine. In our runs both were true at the same time: the
  queue (primary pool) is the symptom, the full machine is the cause.

## 5. Next bottleneck

If the load generator ran on a separate machine and the stack had enough cores, the next limit
would be the **PostgreSQL primary**:
- every write is a transaction with two inserts (task + outbox) and an fsync at commit;
- in degraded mode (Redis unavailable) all reads go to the primary too.

The steps from the SIS #1 design would be: give the primary enough memory for the working set, keep
reads on replicas even when Redis is down (with a different way to know about recent writes, for
example a short-lived flag in the JWT session or sticky routing for the author), and later shard by
`user_id`, since every query already filters by it.
