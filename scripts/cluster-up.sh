#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CLUSTER="smart-money"
NS="smart-money"
KAFKA_CHART_VERSION="32.4.3"
MINIO_CHART_VERSION="17.0.21"
POSTGRESQL_CHART_VERSION="16.4.14"
METRICS_SERVER_CHART_VERSION="3.14.0"
LOCAL_PATH_VERSION="v0.0.30"

step() { printf '\n==> %s\n' "$*"; }

step "1/9 kind cluster ($CLUSTER)"
if kind get clusters | grep -qx "$CLUSTER"; then
    echo "cluster '$CLUSTER' already exists"
else
    kind create cluster --name "$CLUSTER" --config "$ROOT/platform/k8s/kind-config.yaml"
fi

step "2/9 storage class local-path (default)"
SC_NAMES="$(kubectl get sc -o jsonpath='{range .items[*]}{.provisioner}{"\n"}{end}')"
if ! echo "$SC_NAMES" | grep -q 'rancher.io/local-path'; then
    kubectl apply -f "https://raw.githubusercontent.com/rancher/local-path-provisioner/$LOCAL_PATH_VERSION/deploy/local-path-storage.yaml"
fi
DEFAULT_SC="$(kubectl get sc -o jsonpath='{range .items[?(@.metadata.annotations.storageclass\.kubernetes\.io/is-default-class=="true")]}{.metadata.name}{"\n"}{end}' | head -n 1)"
if [ -z "$DEFAULT_SC" ]; then
    TARGET="$(kubectl get sc -o jsonpath='{range .items[*]}{.metadata.name}={.provisioner}{"\n"}{end}' | grep 'rancher.io/local-path' | head -n 1 | cut -d= -f1)"
    kubectl annotate sc "$TARGET" storageclass.kubernetes.io/is-default-class=true --overwrite
    DEFAULT_SC="$TARGET"
fi
echo "default storage class: $DEFAULT_SC"

step "3/9 namespace + resourcequota + limitrange"
kubectl apply -f "$ROOT/platform/k8s/00-namespace.yaml"
kubectl apply -f "$ROOT/platform/k8s/01-resourcequota.yaml"
kubectl apply -f "$ROOT/platform/k8s/02-limitrange.yaml"

step "4/9 helm repos"
helm repo add bitnami https://charts.bitnami.com/bitnami --force-update
helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/ --force-update
helm repo update

step "5/9 install postgresql (chart $POSTGRESQL_CHART_VERSION)"
helm upgrade --install postgresql bitnami/postgresql --version "$POSTGRESQL_CHART_VERSION" -n "$NS" -f "$ROOT/platform/helm/values-postgresql.yaml"

step "6/9 install minio (chart $MINIO_CHART_VERSION)"
helm upgrade --install minio bitnami/minio --version "$MINIO_CHART_VERSION" -n "$NS" -f "$ROOT/platform/helm/values-minio.yaml"

step "7/9 install kafka (chart $KAFKA_CHART_VERSION)"
helm upgrade --install kafka bitnami/kafka --version "$KAFKA_CHART_VERSION" -n "$NS" -f "$ROOT/platform/helm/values-kafka.yaml"

step "8/9 install metrics-server (chart $METRICS_SERVER_CHART_VERSION)"
helm upgrade --install metrics-server metrics-server/metrics-server --version "$METRICS_SERVER_CHART_VERSION" -n metrics-server --create-namespace --set args[0]=--kubelet-insecure-tls

step "9/9 wait for pods ready in $NS"
deadline=$((SECONDS + 600))
while true; do
    total=$(kubectl get pods -n "$NS" --no-headers 2>/dev/null | grep -c . || true)
    ready=$(kubectl get pods -n "$NS" --no-headers 2>/dev/null | awk '$2 ~ /^[0-9]+\/[0-9]+$/ { split($2, a, "/"); if (($3 == "Running" && a[1] == a[2] && a[1] > 0) || $3 == "Completed") c++ } END { print c + 0 }')
    if [ "$total" -gt 0 ] && [ "$ready" -eq "$total" ]; then echo "all $total pods ready"; break; fi
    if [ "$SECONDS" -gt "$deadline" ]; then kubectl get pods -n "$NS"; echo "timeout waiting for pods ready" >&2; exit 1; fi
    sleep 5
done

step "create topics (Job kafka-topics-init)"
kubectl delete job kafka-topics-init -n "$NS" --ignore-not-found
kubectl apply -f "$ROOT/platform/k8s/kafka-topics-job.yaml"
kubectl wait --for=condition=complete job/kafka-topics-init -n "$NS" --timeout=300s
kubectl logs job/kafka-topics-init -n "$NS"

step "smoke produce/consume transfers.v1"
KPOD="$(kubectl get pods -n "$NS" -l app.kubernetes.io/name=kafka -o jsonpath='{.items[0].metadata.name}')"
kubectl exec -n "$NS" "$KPOD" -- bash -c "echo smoke-test-message | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic transfers.v1"
GOT="$(kubectl exec -n "$NS" "$KPOD" -- kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic transfers.v1 --partition 0 --offset earliest --max-messages 1 --timeout-ms 30000)"
echo "consumed: $GOT"
if [ "$GOT" != "smoke-test-message" ]; then echo "smoke test failed" >&2; exit 1; fi

step "summary"
kubectl get all -n "$NS"
kubectl describe resourcequota -n "$NS"
echo
echo "T1.4 cluster is up. Topics: transfers.v1, transfers.v1.dlq"
