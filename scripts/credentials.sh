#!/usr/bin/env bash
# In thông tin đăng nhập các UI/dịch vụ của cluster hiện tại (đọc từ Secret — không lưu trong git).
source "$(dirname "$0")/lib/common.sh"
source "$ROOT/scripts/lib/secrets.sh"

printf '%-12s %-28s %-10s %s\n' "Dịch vụ" "Địa chỉ (staging)" "User" "Mật khẩu"
printf '%-12s %-28s %-10s %s\n' "Grafana" "http://localhost:30300" "admin" "$(secret_value "$MON_NS" grafana-admin admin-password)"
printf '%-12s %-28s %-10s %s\n' "Airflow" "http://localhost:30880" "admin" "$(secret_value "$NS" airflow-secrets admin-password)"
printf '%-12s %-28s %-10s %s\n' "MinIO" "http://localhost:31001" "$(secret_value "$NS" minio-credentials root-user)" "$(secret_value "$NS" minio-credentials root-password)"
printf '%-12s %-28s %-10s %s\n' "Cassandra" "localhost:30942" "cassandra" "$(secret_value "$NS" cassandra-credentials cassandra-password)"
printf '%-12s %-28s %-10s %s\n' "Postgres" "localhost:31432" "postgres" "$(secret_value "$NS" postgresql-credentials postgres-password)"
printf '%-12s %-28s %-10s %s\n' "Redis" "(trong cluster)" "-" "$(secret_value "$NS" redis-credentials redis-password)"
