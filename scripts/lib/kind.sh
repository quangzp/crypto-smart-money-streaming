#!/usr/bin/env bash
# Dựng cluster kind STAGING: registry cục bộ + pull-through cache, kind multi-node, kích thước node.
# (source từ cluster-up.sh)

REG_NAME="kind-registry"
REG_HOST_PORT=5001
# <registry upstream>|<tên container mirror>|<URL upstream cho registry:2 proxy>
MIRRORS=(
    "docker.io|kind-mirror-dockerhub|https://registry-1.docker.io"
    "ghcr.io|kind-mirror-ghcr|https://ghcr.io"
    "quay.io|kind-mirror-quay|https://quay.io"
    "registry.k8s.io|kind-mirror-k8s|https://registry.k8s.io"
)

_run_registry() { # <name> [env...]
    local name="$1"; shift
    if [ "$(docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null)" = "true" ]; then return; fi
    docker rm -f "$name" >/dev/null 2>&1 || true
    docker run -d --restart=always --name "$name" -v "$name-data:/var/lib/registry" "$@" registry:2 >/dev/null
}

ensure_registries() {
    step "registry cục bộ ($REG_NAME → localhost:$REG_HOST_PORT) + pull-through cache"
    _run_registry "$REG_NAME" -p "127.0.0.1:$REG_HOST_PORT:5000"
    local m upstream name url
    for m in "${MIRRORS[@]}"; do
        IFS='|' read -r upstream name url <<<"$m"
        _run_registry "$name" -e "REGISTRY_PROXY_REMOTEURL=$url"
        info "$upstream → $name"
    done
}

ensure_kind_cluster() {
    step "kind cluster '$CLUSTER' (1 control-plane + 3 worker)"
    if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
        info "cluster đã tồn tại"
    else
        kind create cluster --name "$CLUSTER" --config "$ROOT/infra/kind/staging.yaml" --wait 120s
    fi
    kubectl config use-context "kind-$CLUSTER" >/dev/null
}

configure_node_registries() {
    step "containerd trên từng node → registry cục bộ + mirror"
    local m upstream name url node
    for c in "$REG_NAME" $(printf '%s\n' "${MIRRORS[@]}" | cut -d'|' -f2); do
        docker network connect kind "$c" 2>/dev/null || true
    done
    for node in $(kind get nodes --name "$CLUSTER"); do
        docker exec -i "$node" sh -c "mkdir -p /etc/containerd/certs.d/localhost:$REG_HOST_PORT && cat > /etc/containerd/certs.d/localhost:$REG_HOST_PORT/hosts.toml" <<EOF
[host."http://$REG_NAME:5000"]
EOF
        for m in "${MIRRORS[@]}"; do
            IFS='|' read -r upstream name url <<<"$m"
            # mirror trước, upstream thật làm fallback khi mirror lỗi
            docker exec -i "$node" sh -c "mkdir -p /etc/containerd/certs.d/$upstream && cat > /etc/containerd/certs.d/$upstream/hosts.toml" <<EOF
server = "$url"
[host."http://$name:5000"]
  capabilities = ["pull", "resolve"]
EOF
        done
    done
    # KEP-1755: công bố registry cục bộ cho công cụ khác (tilt, skaffold…)
    kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: ConfigMap
metadata:
  name: local-registry-hosting
  namespace: kube-public
data:
  localRegistryHosting.v1: |
    host: "localhost:$REG_HOST_PORT"
    help: "https://kind.sigs.k8s.io/docs/user/local-registry/"
EOF
}

# kind không chia tài nguyên: mỗi node "thấy" toàn bộ RAM/CPU của Docker VM → scheduler tưởng có
# 3× tài nguyên thật. Đặt systemReserved để allocatable mỗi worker ≈ NODE_MEM_GI / NODE_CPU_M.
size_worker_nodes() {
    local mem_gi="${NODE_MEM_GI:-6}" cpu_m="${NODE_CPU_M:-2500}"
    local total_b total_mi ncpu reserve_mi reserve_cpu node
    total_b="$(docker info --format '{{.MemTotal}}')"
    ncpu="$(docker info --format '{{.NCPU}}')"
    total_mi=$((total_b / 1024 / 1024))
    reserve_mi=$((total_mi - mem_gi * 1024))
    reserve_cpu=$((ncpu * 1000 - cpu_m))
    [ "$reserve_mi" -gt 0 ] && [ "$reserve_cpu" -gt 0 ] || die "Docker VM quá nhỏ cho node ${mem_gi}Gi/${cpu_m}m"
    step "kích thước worker: allocatable ≈ ${mem_gi}Gi RAM / ${cpu_m}m CPU (Docker VM: ${total_mi}Mi, ${ncpu} CPU)"
    for node in $(kind get nodes --name "$CLUSTER" | grep worker); do
        if docker exec "$node" grep -q '^systemReserved:' /var/lib/kubelet/config.yaml; then
            info "$node: đã đặt"; continue
        fi
        docker exec "$node" sh -c "printf 'systemReserved:\n  memory: ${reserve_mi}Mi\n  cpu: ${reserve_cpu}m\n' >> /var/lib/kubelet/config.yaml && systemctl restart kubelet"
        info "$node: systemReserved memory=${reserve_mi}Mi cpu=${reserve_cpu}m"
    done
    kubectl wait --for=condition=Ready nodes --all --timeout=120s >/dev/null
}
