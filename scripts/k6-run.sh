#!/usr/bin/env bash
# usage: scripts/k6-run.sh <scenario.js> <out-dir> [KEY=VALUE ...]
source "$(dirname "$0")/lib.sh"
SCRIPT=$1; OUT=$2; shift 2
mkdir -p "$OUT"
cd "$ROOT"
kubectl -n "$NS" create configmap k6-scripts --from-file=loadtest/k6 --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n "$NS" create configmap k6-lib --from-file=loadtest/k6/lib --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n "$NS" create configmap k6-proto --from-file=proto/tasktracker/v1 --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl apply -f deploy/k8s/toolbox.yaml >/dev/null
kubectl -n "$NS" wait --for=condition=Ready pod/toolbox --timeout=120s >/dev/null
kubectl -n "$NS" exec toolbox -- sh -c 'rm -rf /results/*'
kubectl -n "$NS" delete job k6 --ignore-not-found >/dev/null

ENVS=""
for kv in "$@"; do
  ENVS+="            - {name: ${kv%%=*}, value: \"${kv#*=}\"}"$'\n'
done
NODE=$(kubectl -n "$NS" get pod toolbox -o jsonpath='{.spec.nodeName}')

cat <<YAML | kubectl apply -f - >/dev/null
apiVersion: batch/v1
kind: Job
metadata: {name: k6, namespace: $NS}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      nodeName: $NODE
      containers:
        - name: k6
          image: grafana/k6:2.3.0
          args: ["run", "--quiet", "/scripts/$SCRIPT"]
          env:
            - name: JWT_SECRET
              valueFrom: {secretKeyRef: {name: task-tracker, key: JWT_SECRET}}
            - {name: BASE_URL, value: "http://ingress-nginx-controller.ingress-nginx.svc.cluster.local"}
            - {name: GRPC_ADDR, value: "ingress-nginx-controller.ingress-nginx.svc.cluster.local:443"}
            - {name: GRPC_PLAINTEXT, value: "false"}
            - {name: MACHINE, value: "$MACHINE"}
            - {name: TASK_SERVICE_REPLICAS, value: "HPA (see cluster-state.txt)"}
            - {name: CACHE_ENABLED, value: "true"}
            - {name: K6_WEB_DASHBOARD, value: "true"}
            - {name: K6_WEB_DASHBOARD_EXPORT, value: "/results/k6-report.html"}
$ENVS
          resources:
            requests: {cpu: "2", memory: 1Gi}
            limits: {cpu: "4", memory: 2560Mi}
          volumeMounts:
            - {name: scripts, mountPath: /scripts}
            - {name: lib, mountPath: /scripts/lib}
            - {name: proto, mountPath: /proto/tasktracker/v1}
            - {name: results, mountPath: /results}
      volumes:
        - name: scripts
          configMap: {name: k6-scripts}
        - name: lib
          configMap: {name: k6-lib}
        - name: proto
          configMap: {name: k6-proto}
        - name: results
          persistentVolumeClaim: {claimName: k6-results}
YAML

echo "k6 job started: $SCRIPT -> $OUT"
wait_job k6 14400 || echo "k6 job reported failure (thresholds crossed or error)"
kubectl -n "$NS" logs job/k6 > "$OUT/k6.log" 2>&1 || true
kubectl -n "$NS" exec toolbox -- tar cf - -C /results . | tar --force-local -xf - -C "$OUT"
ls "$OUT"
