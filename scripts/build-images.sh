#!/usr/bin/env bash
source "$(dirname "$0")/lib/common.sh"

PLATFORMS="${PLATFORMS:-}"
FORCE="${FORCE:-0}"
CACHE="$ROOT/.cache/apache"

_sha() {
    if command -v "sha$1sum" >/dev/null 2>&1; then "sha$1sum" "$2"; else shasum -a "$1" "$2"; fi
}
sha_ok() {
    [ -f "$1" ] && [ "$(_sha "$2" "$1" | cut -d' ' -f1)" = "$3" ]
}

fetch() {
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

exists_in_registry() {
    local name="${1%%:*}" tag="${1##*:}"
    [ -z "$PLATFORMS" ] || return 1
    if [[ "$REGISTRY" == *.dkr.ecr.*.amazonaws.com ]]; then
        aws ecr describe-images --region "$(cut -d. -f4 <<<"$REGISTRY")" --repository-name "$name" \
            --image-ids imageTag="$tag" >/dev/null 2>&1
        return
    fi
    curl -fsS -o /dev/null \
        -H "Accept: application/vnd.oci.image.index.v1+json,application/vnd.docker.distribution.manifest.v2+json,application/vnd.oci.image.manifest.v1+json" \
        "http://$REGISTRY/v2/$name/manifests/$tag" 2>/dev/null
}

build() {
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

mkdir -p "$CACHE"
# Tarball Apache chỉ dùng cho 2 image này; đã có trên registry thì khỏi tải
if [ "$FORCE" != 1 ] && exists_in_registry "$IMG_HIVE_METASTORE" && exists_in_registry "$IMG_SPARK"; then
    SKIP_FETCH=1
fi
if [ "${SKIP_FETCH:-0}" != 1 ]; then
    need curl
    step "tarball Apache → $CACHE"
    # shellcheck disable=SC2086
    fetch "$APACHE_HADOOP_FILE" 512 "$APACHE_HADOOP_SHA512" $APACHE_HADOOP_URLS
    # shellcheck disable=SC2086
    fetch "$APACHE_SPARK_FILE" 512 "$APACHE_SPARK_SHA512" $APACHE_SPARK_URLS
    # shellcheck disable=SC2086
    fetch "$APACHE_HIVE_FILE" 256 "$APACHE_HIVE_SHA256" $APACHE_HIVE_URLS
fi
[ "${FETCH_ONLY:-0}" = 1 ] && exit 0
need docker

I="$ROOT/infra/images"
build "$IMG_HIVE_METASTORE" "$I/hive-metastore/Dockerfile" "$I/hive-metastore"
build "$IMG_SPARK" "$I/spark/Dockerfile" "$I/spark"
build "$IMG_AIRFLOW" "$I/airflow/Dockerfile" "$ROOT"
build "$IMG_SPARK_JOBS" "$I/spark-jobs/Dockerfile" "$ROOT" --build-arg SPARK_IMAGE="$(img "$IMG_SPARK")"
build "$IMG_PLATFORM" "$ROOT/platform/Dockerfile" "$ROOT"
build "$IMG_SIMULATOR" "$ROOT/simulator/Dockerfile" "$ROOT"
build "$IMG_SMBATCH" "$ROOT/batch/Dockerfile.spark" "$ROOT"

step "xong — image trên $REGISTRY:"
for r in "$IMG_HIVE_METASTORE" "$IMG_SPARK" "$IMG_AIRFLOW" "$IMG_SPARK_JOBS" "$IMG_PLATFORM" "$IMG_SIMULATOR" "$IMG_SMBATCH"; do
    info "$(img "$r")"
done
