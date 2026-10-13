#!/usr/bin/env bash
# Chép *-site.xml từ ConfigMap (mount read-only ở /config) vào $HADOOP_CONF_DIR (core-site: S3A → MinIO).
# Giữ nguyên log4j.properties / hadoop-env.sh mặc định của bản phân phối → log ra stdout (Loki thu).
set -euo pipefail
SRC="${HADOOP_CONFIG_SRC:-/config}"
if [ -d "$SRC" ]; then
    for f in "$SRC"/*.xml; do
        [ -e "$f" ] || continue
        cp -f "$f" "$HADOOP_CONF_DIR/"
    done
fi
