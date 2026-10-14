#!/usr/bin/env bash
set -euo pipefail
kind delete cluster --name smart-money
if [ "${1:-}" = "--all" ]; then
    for c in kind-registry kind-mirror-dockerhub kind-mirror-ghcr kind-mirror-quay kind-mirror-k8s; do
        docker rm -f "$c" >/dev/null 2>&1 || true
        docker volume rm "$c-data" >/dev/null 2>&1 || true
    done
    echo "đã xóa registry + mirror"
fi
