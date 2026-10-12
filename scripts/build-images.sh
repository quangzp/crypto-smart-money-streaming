#!/usr/bin/env bash
# Build các image tự dựng (infra/images/*) và push lên registry.
#
#   staging (mặc định): build cho kiến trúc máy đang chạy, push vào registry cục bộ của kind
#       ./scripts/build-images.sh
#   prod: multi-arch, push lên Artifact Registry
#       REGISTRY=asia-southeast1-docker.pkg.dev/<project>/smart-money PLATFORMS=linux/amd64,linux/arm64 \
#           ./scripts/build-images.sh
#   FORCE=1 để build lại dù image đã có trên registry.
#
# Tarball Apache được tải trên HOST rồi đưa vào build qua named context "apache"
# (xem infra/images/hadoop/Dockerfile — archive.apache.org không tới được qua IPv4 từ một số mạng).
source "$(dirname "$0")/lib/common.sh"

need docker
need curl
PLATFORMS="${PLATFORMS:-}"
FORCE="${FORCE:-0}"
CACHE="$ROOT/.cache/apache"

sha_ok() { # <file> <algo 256|512> <expected>
    [ -f "$1" ] && [ "$(shasum -a "$2" "$1" | cut -d' ' -f1)" = "$3" ]
}

fetch() { # <file> <algo> <sha> <url...>
    local file="$1" algo="$2" sha="$3"; shift 3
    mkdir -p "$CACHE"
    if sha_ok "$CACHE/$file" "$algo" "$sha"; then info "$file đã có (checksum OK)"; return; fi
    for url in "$@"; do
        info "tải $file ← $url"
        if curl -fL --retry 3 --connect-timeout 15 -o "$CACHE/$file.part" "$url" \
            && sha_ok "$CACHE/$file.part" "$algo" "$sha"; then
            mv "$CACHE/$file.part" "$CACHE/$file"; return
        fi
        warn "lỗi tải hoặc sai checksum từ $url — thử nguồn kế tiếp"
    done
    rm -f "$CACHE/$file.part"
    die "không tải được $file"
}

exists_in_registry() { # <image-ref không có registry, vd smart-money/spark:3.5.9-1>
    local name="${1%%:*}" tag="${1##*:}"
    [ -z "$PLATFORMS" ] || return 1 # registry remote: để buildx quyết định
    curl -fsS -o /dev/null \
        -H "Accept: application/vnd.oci.image.index.v1+json,application/vnd.docker.distribution.manifest.v2+json,application/vnd.oci.image.manifest.v1+json" \
        "http://$REGISTRY/v2/$name/manifests/$tag" 2>/dev/null
}

build() { # <image-ref> <dockerfile> <context> [extra args...]
    local ref="$1" dockerfile="$2" context="$3"; shift 3
    if [ "$FORCE" != 1 ] && exists_in_registry "$ref"; then
        info "$(img "$ref") đã có trên registry — bỏ qua (FORCE=1 để build lại)"; return
    fi
    step "build $(img "$ref")"
    if [ -n "$PLATFORMS" ]; then
        docker buildx build --platform "$PLATFORMS" --push \
            --build-context apache="$CACHE" -f "$dockerfile" -t "$(img "$ref")" "$@" "$context"
    else
        docker build --build-context apache="$CACHE" -f "$dockerfile" -t "$(img "$ref")" "$@" "$context"
        docker push "$(img "$ref")" >/dev/null
    fi
}

step "tarball Apache → $CACHE"
# shellcheck disable=SC2086
fetch "$APACHE_HADOOP_FILE" 512 "$APACHE_HADOOP_SHA512" $APACHE_HADOOP_URLS
# shellcheck disable=SC2086
fetch "$APACHE_SPARK_FILE" 512 "$APACHE_SPARK_SHA512" $APACHE_SPARK_URLS
# shellcheck disable=SC2086
fetch "$APACHE_HIVE_FILE" 256 "$APACHE_HIVE_SHA256" $APACHE_HIVE_URLS

I="$ROOT/infra/images"
build "$IMG_HADOOP" "$I/hadoop/Dockerfile" "$I/hadoop"
build "$IMG_HIVE_METASTORE" "$I/hive-metastore/Dockerfile" "$I/hive-metastore" \
    --build-arg HADOOP_IMAGE="$(img "$IMG_HADOOP")"
build "$IMG_SPARK" "$I/spark/Dockerfile" "$I/spark"
build "$IMG_AIRFLOW" "$I/airflow/Dockerfile" "$ROOT"

step "xong — image trên $REGISTRY:"
for r in "$IMG_HADOOP" "$IMG_HIVE_METASTORE" "$IMG_SPARK" "$IMG_AIRFLOW"; do info "$(img "$r")"; done
