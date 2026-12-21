#!/usr/bin/env bash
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
for ref in "$IMG_SPARK" "$IMG_SPARK_JOBS" "$IMG_SMBATCH"; do
    grep -q "/$ref\$" "$ROOT/infra/helm/airflow/values-$ENV_NAME.yaml" \
        || die "airflow values-$ENV_NAME lệch tag với versions.env ($ref)"
done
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
helm repo add kedacore https://kedacore.github.io/charts --force-update >/dev/null
helm repo add headlamp https://kubernetes-sigs.github.io/headlamp/ --force-update >/dev/null
helm repo update >/dev/null

step "2. monitoring (Prometheus Operator CRD trước)"
[ "$ENV_NAME" = "staging" ] && helm_up metrics-server metrics-server/metrics-server "$CHART_METRICS_SERVER" kube-system metrics-server
helm_up kube-prometheus-stack prometheus-community/kube-prometheus-stack "$CHART_KUBE_PROMETHEUS_STACK" "$MON_NS" kube-prometheus-stack \
    --wait --timeout 10m
helm_up keda kedacore/keda "$CHART_KEDA" keda keda --wait --timeout 5m
grafana_dashboards

step "3. kho dữ liệu + spark-operator + log"
helm_up kafka bitnami/kafka "$CHART_KAFKA" "$NS" kafka
helm_up minio bitnami/minio "$CHART_MINIO" "$NS" minio
helm_up cassandra bitnami/cassandra "$CHART_CASSANDRA" "$NS" cassandra
helm_up redis bitnami/redis "$CHART_REDIS" "$NS" redis
helm_up postgresql bitnami/postgresql "$CHART_POSTGRESQL" "$NS" postgresql
helm_up spark-operator spark-operator/spark-operator "$CHART_SPARK_OPERATOR" "$SPARK_OP_NS" spark-operator \
    --wait --timeout 5m
helm_up loki grafana/loki "$CHART_LOKI" "$MON_NS" loki
helm_up alloy grafana/alloy "$CHART_ALLOY" "$MON_NS" alloy
helm_up headlamp headlamp/headlamp "$CHART_HEADLAMP" "$MON_NS" headlamp

step "4. Hive Metastore + Job khởi tạo (overlays/$ENV_NAME)"
kubectl delete job -n "$NS" -l app.kubernetes.io/component=bootstrap --ignore-not-found >/dev/null
kubectl create configmap cassandra-schema -n "$NS" --from-file=schema.cql="$ROOT/platform/src/smplatform/serving/repositories/schema.cql" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl kustomize "$ROOT/infra/k8s/overlays/$ENV_NAME" | render_registry | kubectl apply -f - >/dev/null
info "đã áp manifest"
if ! _has_secret "$NS" infura-api-key; then
    kubectl scale deploy/rpc-ingester -n "$NS" --replicas=0 >/dev/null
    info "rpc-ingester tắt (chưa có infura-api-key)"
fi
if _has_secret "$NS" telegram-credentials; then
    kubectl scale deploy/telegram-notifier -n "$NS" --replicas=1 >/dev/null
    info "telegram-notifier bật (có telegram-credentials)"
fi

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

step "7. Batching: database smart_money + pool Airflow lake_writer"
kubectl exec -i -n "$NS" postgresql-0 -c postgresql -- \
    sh -c 'PGPASSWORD="$POSTGRES_PASSWORD" psql -U postgres -h 127.0.0.1 -v ON_ERROR_STOP=1 -q' >/dev/null <<SQL
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'smbatch') THEN
    CREATE ROLE smbatch LOGIN PASSWORD '$(secret_value "$NS" smbatch-postgres password)';
  ELSE
    ALTER ROLE smbatch PASSWORD '$(secret_value "$NS" smbatch-postgres password)';
  END IF;
END \$\$;
SELECT 'CREATE DATABASE smart_money OWNER smbatch'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'smart_money')\gexec
SQL
info "postgres: role smbatch, database smart_money"
kubectl exec -n "$NS" deploy/airflow-scheduler -c scheduler -- \
    airflow pools set lake_writer 1 "Delta single writer" >/dev/null
info "airflow: pool lake_writer (1 slot)"

step "xong — cluster $ENV_NAME"
kubectl get pods -n "$NS" -o wide --sort-by=.spec.nodeName | awk '{print $1, $2, $3, $7}' | column -t
if [ "$ENV_NAME" = "staging" ]; then
    cat <<EOF

  Grafana     http://localhost:30300   (./scripts/credentials.sh để xem mật khẩu)
  Airflow     http://localhost:30880
  MinIO       http://localhost:31001   (console, lakehouse) · API localhost:31000
  Cassandra   localhost:30942          (cqlsh)
  Dashboard   kubectl -n $NS port-forward svc/metrics-api 8080:80   → http://localhost:8080
  Headlamp    kubectl -n $MON_NS port-forward svc/headlamp 4466:80   → http://localhost:4466   (token: ./scripts/credentials.sh)

  Kiểm tra:   ./scripts/smoke-test.sh
EOF
fi
