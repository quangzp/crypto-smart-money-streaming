#!/usr/bin/env bash
# Entrypoint Hive Metastore.
#   schema       — khởi tạo schema Postgres nếu chưa có (chạy trong Job, idempotent)
#   wait-schema  — chờ schema sẵn sàng (init container của Deployment)
#   metastore    — chạy Thrift metastore :9083 (mặc định)
# hive-site.xml lấy từ ConfigMap (/config/hive-site.xml.tmpl), mật khẩu DB thế từ env
# HIVE_DB_PASSWORD (Secret) → không có secret nào nằm trong git/ConfigMap.
set -euo pipefail

/opt/scripts/load-config.sh
sed "s|__HIVE_DB_PASSWORD__|${HIVE_DB_PASSWORD:?HIVE_DB_PASSWORD chưa set}|" \
    /config/hive-site.xml.tmpl > "$HIVE_HOME/conf/hive-site.xml"

export HADOOP_HEAPSIZE="${HADOOP_HEAPSIZE:-256}"

case "${1:-metastore}" in
    schema)
        if schematool -dbType postgres -info >/dev/null 2>&1; then
            echo "metastore schema đã tồn tại — bỏ qua"
        else
            schematool -dbType postgres -initSchema
        fi
        ;;
    wait-schema)
        until schematool -dbType postgres -info >/dev/null 2>&1; do
            echo "chờ metastore schema..."; sleep 5
        done
        ;;
    metastore)
        exec hive --service metastore -p 9083
        ;;
    *)
        exec "$@"
        ;;
esac
