#!/usr/bin/env bash
# Dựng toàn bộ hạ tầng Smart Money Platform (idempotent — chạy lại an toàn).
#
#   ./scripts/cluster-up.sh            # staging: kind 1 control-plane + 3 worker trên máy này
#   ./scripts/cluster-up.sh prod       # prod: kubectl context đang trỏ GKE, REGISTRY=<Artifact Registry>
#
# Thứ tự (theo phụ thuộc):
#   0. cluster + registry (staging)  →  build/push image tự dựng
#   1. Namespace, PriorityClass  →  Secret ngẫu nhiên
#   2. monitoring (CRD ServiceMonitor phải có trước các chart khác)
#   3. kho dữ liệu: Kafka (KRaft), MinIO (lakehouse), Cassandra, Redis, Postgres + spark-operator, Loki, Alloy
#   4. Hive Metastore + RBAC + Job khởi tạo (kustomize overlay theo môi trường)
#   5. Airflow + kafka-exporter
#   6. chờ mọi thứ Ready → Job topic/MinIO/schema hoàn tất → in endpoint
# Kiểm tra sau khi dựng: ./scripts/smoke-test.sh
source "$(dirname "$0")/lib/common.sh"
source "$ROOT/scripts/lib/secrets.sh"

ENV_NAME="${1:-${ENV_NAME:-staging}}"
export ENV_NAME
[ -d "$ROOT/infra/k8s/overlays/$ENV_NAME" ] || die "môi trường '$ENV_NAME' không tồn tại (staging|prod)"
need kubectl
need helm
need docker

if [ "$ENV_NAME" = "staging" ]; then
    need kind
    source "$ROOT/scripts/lib/kind.sh"
    ensure_registries
    ensure_kind_cluster
    configure_node_registries
    size_worker_nodes
    "$ROOT/scripts/build-images.sh"
else
    ctx="$(kubectl config current-context)"
    [[ "$ctx" != kind-* ]] || die "ENV=prod nhưng context hiện tại là '$ctx'"
    [ "$REGISTRY" != "localhost:5001" ] || die "prod cần REGISTRY=<Artifact Registry> (terraform output registry)"
    info "context: $ctx · registry: $REGISTRY (image build bằng ./scripts/gcp.sh build)"
fi

step "kiểm tra tag image overlay khớp infra/versions.env"
for ref in "$IMG_HIVE_METASTORE" "$IMG_PLATFORM" "$IMG_SIMULATOR" "$IMG_SPARK_JOBS"; do
    grep -q "newTag: ${ref##*:}" "$ROOT/infra/k8s/overlays/$ENV_NAME/kustomization.yaml" \
        || die "overlays/$ENV_NAME lệch tag với versions.env ($ref)"
done
grep -q "tag: ${IMG_AIRFLOW##*:}" "$ROOT/infra/helm/airflow/values.yaml" || die "airflow tag lệch versions.env"
info "OK"

step "1. Namespace + PriorityClass"
kubectl apply -k "$ROOT/infra/k8s/cluster" >/dev/null
ensure_secrets

step "helm repos"
helm repo add bitnami https://charts.bitnami.com/bitnami --force-update >/dev/null
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update >/dev/null
helm repo add grafana https://grafana.github.io/helm-charts --force-update >/dev/null
helm repo add spark-operator https://kubeflow.github.io/spark-operator --force-update >/dev/null
helm repo add apache-airflow https://airflow.apache.org --force-update >/dev/null
helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/ --force-update >/dev/null
helm repo update >/dev/null

step "2. monitoring (Prometheus Operator CRD trước)"
[ "$ENV_NAME" = "staging" ] && helm_up metrics-server metrics-server/metrics-server "$CHART_METRICS_SERVER" kube-system metrics-server
helm_up kube-prometheus-stack prometheus-community/kube-prometheus-stack "$CHART_KUBE_PROMETHEUS_STACK" "$MON_NS" kube-prometheus-stack \
    --wait --timeout 10m

step "3. kho dữ liệu + spark-operator + log"
helm_up kafka bitnami/kafka "$CHART_KAFKA" "$NS" kafka
helm_up minio bitnami/minio "$CHART_MINIO" "$NS" minio
helm_up cassandra bitnami/cassandra "$CHART_CASSANDRA" "$NS" cassandra
helm_up redis bitnami/redis "$CHART_REDIS" "$NS" redis
helm_up postgresql bitnami/postgresql "$CHART_POSTGRESQL" "$NS" postgresql
helm_up spark-operator spark-operator/spark-operator "$CHART_SPARK_OPERATOR" "$SPARK_OP_NS" spark-operator
helm_up loki grafana/loki "$CHART_LOKI" "$MON_NS" loki
helm_up alloy grafana/alloy "$CHART_ALLOY" "$MON_NS" alloy

step "4. Hive Metastore + Job khởi tạo (overlays/$ENV_NAME)"
# Job là bất biến → xóa bản cũ (nếu còn) để áp lại được
kubectl delete job -n "$NS" -l app.kubernetes.io/component=bootstrap --ignore-not-found >/dev/null
# schema Cassandra: 1 nguồn duy nhất trong code (platform/src/smplatform/serve/schema.cql)
kubectl create configmap cassandra-schema -n "$NS" --from-file=schema.cql="$ROOT/platform/src/smplatform/serve/schema.cql" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl kustomize "$ROOT/infra/k8s/overlays/$ENV_NAME" | render_registry | kubectl apply -f - >/dev/null
info "đã áp manifest"

step "5. Airflow + kafka-exporter"
helm_up airflow apache-airflow/airflow "$CHART_AIRFLOW" "$NS" airflow \
    --set "createUserJob.defaultUser.password=$(secret_value "$NS" airflow-secrets admin-password)"
helm_up kafka-exporter prometheus-community/prometheus-kafka-exporter "$CHART_KAFKA_EXPORTER" "$MON_NS" kafka-exporter

step "6. chờ toàn bộ workload Ready (lần đầu ~10–15 phút: kéo image + Cassandra khởi động tuần tự)"
for ns in "$NS" "$SPARK_OP_NS" "$MON_NS"; do
    for res in $(kubectl get statefulset,deployment -n "$ns" -o name); do
        wait_rollout "$ns" "$res" 1200s
    done
done
wait_job "$NS" kafka-topics-init
wait_job "$NS" minio-setup
wait_job "$NS" hive-metastore-schema
wait_job "$NS" cassandra-schema

step "xong — cluster $ENV_NAME"
kubectl get pods -n "$NS" -o wide --sort-by=.spec.nodeName | awk '{print $1, $2, $3, $7}' | column -t
if [ "$ENV_NAME" = "staging" ]; then
    cat <<EOF

  Grafana     http://localhost:30300   (./scripts/credentials.sh để xem mật khẩu)
  Airflow     http://localhost:30880
  MinIO       http://localhost:31001   (console, lakehouse) · API localhost:31000
  Cassandra   localhost:30942          (cqlsh)
  Dashboard   kubectl -n $NS port-forward svc/metrics-api 8080:80   → http://localhost:8080

  Kiểm tra:   ./scripts/smoke-test.sh
EOF
fi
