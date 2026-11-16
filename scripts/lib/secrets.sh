#!/usr/bin/env bash

_rand() { LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c "${1:-24}"; }
_fernet() { python3 -c 'import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())'; }

_has_secret() { kubectl get secret "$2" -n "$1" >/dev/null 2>&1; }

_dotenv() {
    sed -n "s/^$1=//p" "$ROOT/.env" | tail -1 | sed -E \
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
    if ! _has_secret "$NS" etherscan-api-key && [ -f "$ROOT/.env" ]; then
        local es_key
        es_key="$(sed -n 's/^ETHERSCAN_API_KEY=//p' "$ROOT/.env" | tail -1)"
        if [ -n "$es_key" ]; then
            kubectl create secret generic etherscan-api-key -n "$NS" \
                --from-literal=api-key="$es_key" >/dev/null
            info "etherscan-api-key (từ .env)"
        fi
    fi

    if ! _has_secret "$NS" infura-api-key && [ -f "$ROOT/.env" ]; then
        local infura_key
        infura_key="$(sed -n 's/^INFURA_API_KEY=//p' "$ROOT/.env" | tail -1)"
        if [ -n "$infura_key" ]; then
            kubectl create secret generic infura-api-key -n "$NS" \
                --from-literal=api-key="$infura_key" >/dev/null
            info "infura-api-key (từ .env)"
        fi
    fi

    if [ -f "$ROOT/.env" ]; then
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

    if ! _has_secret "$MON_NS" grafana-admin; then
        kubectl create secret generic grafana-admin -n "$MON_NS" \
            --from-literal=admin-user=admin --from-literal=admin-password="$(_rand 16)" >/dev/null
        info "grafana-admin"
    fi
}
