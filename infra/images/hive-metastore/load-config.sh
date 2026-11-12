#!/usr/bin/env bash
set -euo pipefail
SRC="${HADOOP_CONFIG_SRC:-/config}"
if [ -d "$SRC" ]; then
    for f in "$SRC"/*.xml; do
        [ -e "$f" ] || continue
        cp -f "$f" "$HADOOP_CONF_DIR/"
    done
fi
