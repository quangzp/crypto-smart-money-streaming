#!/usr/bin/env bash

# File khóa tùy chọn; ENV_FILE=/dev/null để triển khai không dùng khóa nào
ENV_FILE="${ENV_FILE:-$ROOT/.env}"

_rand() { LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c "${1:-24}"; }
_fernet() { openssl rand -base64 32 | tr '+/' '-_' | tr -d '\r\n'; }

_has_secret() { kubectl get secret "$2" -n "$1" >/dev/null 2>&1; }

_dotenv() {
    sed -n "s/^$1=//p" "${2:-$ENV_FILE}" | tail -1 | sed -E \
        -e 's/\r$//' -e 's/^"([^"]*)".*/\1/' -e "s/^'([^']*)'.*/\1/" -e 's/[[:space:]]+#.*$//' -e 's/[[:space:]]+$//'
}

secret_value() {
    kubectl get secret "$2" -n "$1" -o "jsonpath={.data.$3}" | base64 -d
}

ensure_secrets() {
    step "Secrets (sinh ngẫu nhiên nếu chưa có)"

    if ! _has_secret "$NS" postgresql-credentials; then
        kubectl create secret generic postgresql-credentials -n "$NS" \
            --from-literal=postgres-password="$(_rand)" \
            --from-literal=hive-password="$(_rand)" \
            --from-literal=airflow-password="$(_rand)" >/dev/null
        info "postgresql-credentials"
    fi
    local hive_pw airflow_pw
    hive_pw="$(secret_value "$NS" postgresql-credentials hive-password)"
    airflow_pw="$(secret_value "$NS" postgresql-credentials airflow-password)"

    if ! _has_secret "$NS" postgresql-initdb; then
        kubectl create secret generic postgresql-initdb -n "$NS" --from-literal=init.sql="
CREATE ROLE hive LOGIN PASSWORD '$hive_pw';
CREATE DATABASE metastore OWNER hive;
CREATE ROLE airflow LOGIN PASSWORD '$airflow_pw';
CREATE DATABASE airflow OWNER airflow;
" >/dev/null
        info "postgresql-initdb"
    fi

    if ! _has_secret "$NS" cassandra-credentials; then
        kubectl create secret generic cassandra-credentials -n "$NS" \
            --from-literal=cassandra-password="$(_rand)" >/dev/null
        info "cassandra-credentials"
    fi
    if ! _has_secret "$NS" redis-credentials; then
        kubectl create secret generic redis-credentials -n "$NS" \
            --from-literal=redis-password="$(_rand)" >/dev/null
        info "redis-credentials"
    fi
    if ! _has_secret "$NS" minio-credentials; then
        kubectl create secret generic minio-credentials -n "$NS" \
            --from-literal=root-user="admin" --from-literal=root-password="$(_rand)" >/dev/null
        info "minio-credentials"
    fi
    if ! _has_secret "$NS" lakehouse-s3; then
        kubectl create secret generic lakehouse-s3 -n "$NS" \
            --from-literal=access-key="lakehouse" --from-literal=secret-key="$(_rand 32)" >/dev/null
        info "lakehouse-s3"
    fi
    if ! _has_secret "$NS" etherscan-api-key && [ -f "$ENV_FILE" ]; then
        local es_key
        es_key="$(sed -n 's/^ETHERSCAN_API_KEY=//p' "$ENV_FILE" | tail -1)"
        if [ -n "$es_key" ]; then
            kubectl create secret generic etherscan-api-key -n "$NS" \
                --from-literal=api-key="$es_key" >/dev/null
            info "etherscan-api-key (từ .env)"
        fi
    fi

    if ! _has_secret "$NS" infura-api-key && [ -f "$ENV_FILE" ]; then
        local infura_key
        infura_key="$(sed -n 's/^INFURA_API_KEY=//p' "$ENV_FILE" | tail -1)"
        if [ -n "$infura_key" ]; then
            kubectl create secret generic infura-api-key -n "$NS" \
                --from-literal=api-key="$infura_key" >/dev/null
            info "infura-api-key (từ .env)"
        fi
    fi

    if [ -f "$ENV_FILE" ]; then
        local discord_token
        discord_token="$(_dotenv DISCORD_BOT_TOKEN)"
        if [ -n "$discord_token" ]; then
            kubectl create secret generic discord-credentials -n "$NS" \
                --from-literal=bot-token="$discord_token" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
            kubectl create configmap discord-config -n "$NS" \
                --from-literal=channel-id="$(_dotenv DISCORD_CHANNEL_ID)" \
                --from-literal=enabled="$(_dotenv DISCORD_ENABLED)" \
                --from-literal=dry-run="$(_dotenv NOTIFICATION_DRY_RUN)" \
                --dry-run=client -o yaml | kubectl apply -f - >/dev/null
            info "discord-credentials, discord-config (từ .env)"
        fi
    fi

    if [ -f "$ENV_FILE" ]; then
        local tg_token tg_chat
        tg_token="$(_dotenv TELEGRAM_BOT_TOKEN)"
        tg_chat="$(_dotenv TELEGRAM_CHAT_ID)"
        if [ -n "$tg_token" ] && [ -n "$tg_chat" ]; then
            kubectl create secret generic telegram-credentials -n "$NS" \
                --from-literal=bot-token="$tg_token" \
                --from-literal=chat-id="$tg_chat" \
                --from-literal=min-severity="$(_dotenv TELEGRAM_MIN_SEVERITY | grep . || echo HIGH)" \
                --dry-run=client -o yaml | kubectl apply -f - >/dev/null
            info "telegram-credentials (từ .env)"
        fi
    fi

    if ! _has_secret "$NS" airflow-metadata; then
        kubectl create secret generic airflow-metadata -n "$NS" \
            --from-literal=connection="postgresql://airflow:$airflow_pw@postgresql.$NS.svc.cluster.local:5432/airflow" >/dev/null
        info "airflow-metadata"
    fi
    if ! _has_secret "$NS" airflow-secrets; then
        local minio_user minio_pw
        minio_user="$(secret_value "$NS" minio-credentials root-user)"
        minio_pw="$(secret_value "$NS" minio-credentials root-password)"
        kubectl create secret generic airflow-secrets -n "$NS" \
            --from-literal=fernet-key="$(_fernet)" \
            --from-literal=api-secret-key="$(_rand 32)" \
            --from-literal=jwt-secret="$(_rand 32)" \
            --from-literal=webserver-secret-key="$(_rand 32)" \
            --from-literal=admin-password="$(_rand 16)" \
            --from-literal=minio-logs-conn="{\"conn_type\": \"aws\", \"login\": \"$minio_user\", \"password\": \"$minio_pw\", \"extra\": {\"endpoint_url\": \"http://minio.$NS.svc.cluster.local:9000\", \"region_name\": \"us-east-1\"}}" >/dev/null
        info "airflow-secrets"
    fi

    if ! _has_secret "$NS" lab-auth; then
        kubectl create secret generic lab-auth -n "$NS" --from-literal=password="$(_rand 20)" >/dev/null
        info "lab-auth"
    fi
    if ! _has_secret "$NS" smbatch-postgres; then
        kubectl create secret generic smbatch-postgres -n "$NS" --from-literal=password="$(_rand)" >/dev/null
        info "smbatch-postgres"
    fi
    local svc="$NS.svc.cluster.local" lake="s3://lakehouse/lake/batch"
    local s3_endpoint="http://minio.$svc:9000" s3_user s3_pw s3_http=true s3_region=us-east-1 s3_cput=""
    s3_user="$(secret_value "$NS" lakehouse-s3 access-key)"
    s3_pw="$(secret_value "$NS" lakehouse-s3 secret-key)"
    local batch_lake="${BATCH_LAKE:-$([ -f "$ROOT/.env.r2" ] && echo r2 || echo minio)}"
    if [ "$batch_lake" = r2 ]; then
        [ -f "$ROOT/.env.r2" ] || die "BATCH_LAKE=r2 cần file .env.r2 (xem Doc/R2.md)"
        s3_endpoint="$(_dotenv MINIO_ENDPOINT "$ROOT/.env.r2")"
        s3_user="$(_dotenv MINIO_ROOT_USER "$ROOT/.env.r2")"
        s3_pw="$(_dotenv MINIO_ROOT_PASSWORD "$ROOT/.env.r2")"
        s3_http=false s3_region=auto s3_cput=etag
        lake="${R2_LAKE_URI:-s3://smart-money-dev/cluster/lake/batch}"
        [ -n "$s3_endpoint" ] && [ -n "$s3_user" ] && [ -n "$s3_pw" ] || die ".env.r2 thiếu MINIO_ENDPOINT/USER/PASSWORD"
    fi
    kubectl create secret generic smbatch-env -n "$NS" \
        --from-literal=MINIO_ENDPOINT="$s3_endpoint" \
        --from-literal=MINIO_ROOT_USER="$s3_user" \
        --from-literal=MINIO_ROOT_PASSWORD="$s3_pw" \
        --from-literal=MINIO_ALLOW_HTTP="$s3_http" \
        --from-literal=AWS_REGION="$s3_region" \
        ${s3_cput:+--from-literal=LAKE_CONDITIONAL_PUT="$s3_cput"} \
        ${BATCH_START_BLOCK:+--from-literal=BATCH_START_BLOCK="$BATCH_START_BLOCK"} \
        --from-literal=POSTGRES_DSN="postgresql://smbatch:$(secret_value "$NS" smbatch-postgres password)@postgresql.$svc:5432/smart_money" \
        --from-literal=CASSANDRA_HOSTS="cassandra.$svc" \
        --from-literal=CASSANDRA_USER=cassandra \
        --from-literal=CASSANDRA_PASSWORD="$(secret_value "$NS" cassandra-credentials cassandra-password)" \
        --from-literal=API_BASE_URL="http://simulator.$svc:8000" \
        --from-literal=RAW_ZONE_URI="$lake/raw" \
        --from-literal=BRONZE_URI="$lake/bronze/transfers" \
        --from-literal=PRICES_URI="$lake/gold/prices_daily" \
        --from-literal=SILVER_URI="$lake/silver/transfers" \
        --from-literal=STREAM_CHECKPOINT_URI="$lake/silver/checkpoints/silver" \
        --from-literal=STREAM_QUARANTINE_URI="$lake/silver/quarantine" \
        --from-literal=STREAM_QUALITY_URI="$lake/silver/quality_runs" \
        --from-literal=GOLD_URI="$lake/gold" \
        --from-literal=GOLD_CONFIG=/app/config/gold.yaml \
        --from-literal=SEED_ADDRESSES=/app/config/seed_addresses.yaml \
        --from-literal=MANUAL_LABELS=/app/config/manual_labels.yaml \
        --from-literal=SPARK_EXTRA_PACKAGES=org.apache.hadoop:hadoop-aws:3.3.4 \
        --dry-run=client -o yaml | kubectl apply -f - >/dev/null
    info "smbatch-env (Batching → $batch_lake: $lake)"

    if ! _has_secret "$MON_NS" grafana-admin; then
        kubectl create secret generic grafana-admin -n "$MON_NS" \
            --from-literal=admin-user=admin --from-literal=admin-password="$(_rand 16)" >/dev/null
        info "grafana-admin"
    fi
}
