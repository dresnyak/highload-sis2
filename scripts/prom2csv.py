import argparse, csv, json, os, urllib.parse, urllib.request

QUERIES = {
    "rps": 'sum(rate(http_requests_total[30s])) + sum(rate(rpc_requests_total[30s]) or vector(0))',
    "rps_by_pod": 'sum by (pod) (rate(http_requests_total[30s])) + sum by (pod) (rate(rpc_requests_total[30s]))',
    "errors_5xx": 'sum(rate(http_requests_total{code=~"5.."}[30s])) or vector(0)',
    "errors_429": 'sum(rate(http_requests_total{code="429"}[30s])) or vector(0)',
    "p99_http": 'histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket[30s])))',
    "p95_http": 'histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket[30s])))',
    "p99_grpc": 'histogram_quantile(0.99, sum by (le) (rate(rpc_request_duration_seconds_bucket[30s])))',
    "replicas": 'kube_deployment_status_replicas_available{deployment="task-service"}',
    "hpa_desired": 'kube_horizontalpodautoscaler_status_desired_replicas{horizontalpodautoscaler="task-service"}',
    "cpu_by_pod": 'sum by (pod) (rate(container_cpu_usage_seconds_total{namespace="task-tracker",container!="",container!="POD"}[30s]))',
    "cpu_task_service_vs_request": 'sum(rate(container_cpu_usage_seconds_total{namespace="task-tracker",container="task-service"}[30s])) / sum(kube_pod_container_resource_requests{namespace="task-tracker",container="task-service",resource="cpu"})',
    "node_cpu": '1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[30s]))',
    "pgx_acquired": 'sum by (pool) (pgxpool_acquired_conns)',
    "pgx_wait_rate": 'sum by (pool) (rate(pgxpool_empty_acquire_total[30s]))',
    "outbox_rows": 'max(outbox_rows)',
    "outbox_age": 'max(outbox_oldest_age_seconds)',
    "event_latency_p99": 'histogram_quantile(0.99, sum by (le) (rate(event_e2e_latency_seconds_bucket[30s])))',
    "consumer_lag": 'sum(consumer_lag)',
    "consumer_records": 'sum(rate(consumer_records_total[30s]))',
    "consumer_duplicates": 'sum(consumer_duplicates_total)',
    "consumer_dlq": 'sum(consumer_dlq_total)',
    "consumer_paused": 'max(consumer_paused)',
    "relay_published": 'sum(rate(relay_published_total[30s]))',
    "relay_leader": 'relay_is_leader',
    "breaker_state": 'max by (name) (circuit_breaker_state)',
    "bulkhead_rejected": 'sum by (kind) (rate(bulkhead_rejected_total[30s]))',
    "ratelimit_rejected": 'sum by (backend) (rate(ratelimit_rejected_total[30s]))',
    "cache_hit_ratio": 'sum(rate(cache_hits_total[30s])) / (sum(rate(cache_hits_total[30s])) + sum(rate(cache_misses_total[30s])))',
    "redis_errors": 'sum(rate(cache_redis_errors_total[30s]))',
}

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--step", default="5")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    for name, q in QUERIES.items():
        params = urllib.parse.urlencode({"query": q, "start": a.start, "end": a.end, "step": a.step})
        with urllib.request.urlopen(f"{a.url}/api/v1/query_range?{params}", timeout=60) as r:
            data = json.load(r)
        with open(os.path.join(a.out, name + ".csv"), "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["timestamp", "series", "value"])
            for series in data.get("data", {}).get("result", []):
                label = ",".join(f"{k}={v}" for k, v in sorted(series["metric"].items()) if k != "__name__") or name
                for ts, v in series["values"]:
                    w.writerow([ts, label, v])
    print(f"wrote {len(QUERIES)} csv files to {a.out}")

if __name__ == "__main__":
    main()
