#!/usr/bin/env bash
source "$(dirname "$0")/lib/common.sh"

TF_DIR="$ROOT/infra/gcp/terraform"
usage() {
    cat <<EOF
./scripts/gcp.sh <lệnh>
  preflight  kiểm đăng nhập, billing, quota CPU/đĩa
  price      đơn giá E2 + pd-balanced thật
  state      tạo bucket GCS cho Terraform state (1 lần)
  infra      terraform apply: cluster, node pool, Artifact Registry
  build      Cloud Build các image (amd64) lên Artifact Registry
  deploy     get-credentials + cluster-up.sh prod
  pause      tắt VM (chỉ còn tiền đĩa)
  resume     bật lại VM
  cost       liệt kê VM và đĩa đang tính tiền
  destroy    xoá namespace, cluster và soát đĩa mồ côi
EOF
}
case "${1:-help}" in preflight|state|infra|build|deploy|pause|resume|price|cost|destroy) ;; *) usage; exit 0 ;; esac
need gcloud

tfvar() {
    [ -f "$TF_DIR/terraform.tfvars" ] || die "thiếu $TF_DIR/terraform.tfvars (cp terraform.tfvars.example)"
    local v
    v="$(sed -nE "s/^[[:space:]]*$1[[:space:]]*=[[:space:]]*\"?([^\"#[:space:]]*)\"?.*/\1/p" "$TF_DIR/terraform.tfvars" | head -1)"
    printf '%s' "${v:-${2:-}}"
}
PROJECT="$(tfvar project_id)"
[ -n "$PROJECT" ] || die "terraform.tfvars chưa có project_id"
REGION="$(tfvar region asia-southeast1)"
ZONE="${REGION}-a"
CLUSTER_NAME="smart-money"
REGISTRY="$REGION-docker.pkg.dev/$PROJECT/smart-money"
export REGISTRY
G=(gcloud --project "$PROJECT")

case "${1:-help}" in
preflight)
    step "tài khoản + project"
    acct="$(gcloud auth list --filter=status:ACTIVE --format='value(account)')"
    [ -n "$acct" ] || die "chưa đăng nhập: gcloud auth login && gcloud auth application-default login"
    info "account: $acct · project: $PROJECT · region: $REGION"
    billing="$("${G[@]}" billing projects describe "$PROJECT" --format='value(billingEnabled)' 2>/dev/null || true)"
    [ "$billing" = "True" ] && info "billing: bật" || warn "billing chưa bật/không đọc được — gắn billing account dùng thử cho project"
    step "quota region $REGION (dùng thử KHÔNG xin tăng quota được)"
    vcpu() { local n="${1##*-}"; [[ "$n" =~ ^[0-9]+$ ]] && echo "$n" || echo 4; }
    cpus=$(( 3 * $(vcpu "$(tfvar data_machine_type e2-standard-4)") * $(tfvar data_max_nodes_per_zone 2) ))
    [ "$(tfvar spot_pool_enabled true)" = "false" ] \
        || cpus=$(( cpus + $(vcpu "$(tfvar spot_machine_type e2-standard-4)") * $(tfvar spot_max_nodes 1) ))
    info "terraform.tfvars cần tối đa $cpus vCPU (pool data chạm trần autoscale + pool Spot)"
    "${G[@]}" compute regions describe "$REGION" --format=json 2>/dev/null | NEED_CPUS="$cpus" python3 -c '
import json, os, sys
need = {"CPUS": int(os.environ["NEED_CPUS"]), "SSD_TOTAL_GB": 0, "DISKS_TOTAL_GB": 400, "IN_USE_ADDRESSES": 4}
for q in json.load(sys.stdin).get("quotas", []):
    if q["metric"] in need:
        m, lim = q["metric"], q["limit"]
        free = lim - q["usage"]
        ok = "OK " if free >= need[m] else "THIẾU"
        print(f"    [{ok}] {m:<18} còn {free:>6.0f} / {lim:.0f} (cần ~{need[m]})")
' || warn "chưa đọc được quota (bật compute API: gcloud services enable compute.googleapis.com)"
    warn "tài khoản dùng thử (Free Trial) còn giới hạn tổng vCPU chạy cùng lúc, có thể thấp hơn quota region ở trên"
    info "thiếu → data_machine_type=e2-highmem-2, data_max_nodes_per_zone=1, spot_pool_enabled=false; hoặc Upgrade tài khoản (giữ credit còn lại)"
    ;;
state)
    BUCKET="gs://$PROJECT-tfstate"
    if "${G[@]}" storage buckets describe "$BUCKET" >/dev/null 2>&1; then
        info "$BUCKET đã có"
    else
        "${G[@]}" storage buckets create "$BUCKET" --location "$REGION" --uniform-bucket-level-access --public-access-prevention
        "${G[@]}" storage buckets update "$BUCKET" --versioning
        info "đã tạo $BUCKET (versioning bật)"
    fi
    ;;
infra)
    need terraform
    terraform -chdir="$TF_DIR" init -upgrade -input=false -backend-config="bucket=$PROJECT-tfstate" >/dev/null \
        || die "init lỗi — đã chạy './scripts/gcp.sh state' chưa?"
    terraform -chdir="$TF_DIR" apply
    [ -f "$ROOT/infra/team/members.yaml" ] && info "thành viên: ./scripts/team.sh để tạo namespace dev-<name>"
    ;;
build)
    sa="$(terraform -chdir="$TF_DIR" output -raw builder_service_account)"
    step "Cloud Build → $REGISTRY"
    "${G[@]}" builds submit "$ROOT" --config "$ROOT/infra/gcp/cloudbuild.yaml" \
        --service-account "$sa" --region "$REGION" \
        --substitutions "_REGISTRY=${REGISTRY%/smart-money},_FORCE=${FORCE:-0}"
    ;;
deploy)
    "${G[@]}" container clusters get-credentials "$CLUSTER_NAME" --zone "$ZONE"
    "$ROOT/scripts/cluster-up.sh" prod
    ;;
pause)
    step "dừng VM (dữ liệu nằm trên PD — vẫn tính tiền đĩa ~\$0.1/GB-tháng)"
    "${G[@]}" container node-pools update data --cluster "$CLUSTER_NAME" --zone "$ZONE" \
        --no-enable-autoscaling --quiet 2>/dev/null || true
    "${G[@]}" container clusters resize "$CLUSTER_NAME" --zone "$ZONE" --node-pool data --num-nodes 0 --quiet
    "${G[@]}" container node-pools update batch-spot --cluster "$CLUSTER_NAME" --zone "$ZONE" \
        --enable-autoscaling --min-nodes 0 --max-nodes 0 --quiet 2>/dev/null || true
    ;;
resume)
    step "bật lại node pool data (data_nodes_per_zone node/zone) — pod StatefulSet gắn lại đúng PD trong zone cũ"
    "${G[@]}" container clusters resize "$CLUSTER_NAME" --zone "$ZONE" --node-pool data --num-nodes "$(tfvar data_nodes_per_zone 1)" --quiet
    if [ "$(tfvar data_max_nodes_per_zone 2)" -gt "$(tfvar data_nodes_per_zone 1)" ]; then
        "${G[@]}" container node-pools update data --cluster "$CLUSTER_NAME" --zone "$ZONE" \
            --enable-autoscaling --min-nodes "$(tfvar data_nodes_per_zone 1)" \
            --max-nodes "$(tfvar data_max_nodes_per_zone 2)" --quiet
    fi
    "${G[@]}" container node-pools update batch-spot --cluster "$CLUSTER_NAME" --zone "$ZONE" \
        --enable-autoscaling --min-nodes 0 --max-nodes "$(tfvar spot_max_nodes 1)" --quiet 2>/dev/null || true
    ;;
price)
    step "đơn giá E2 + pd-balanced tại $REGION (USD)"
    tok="$(gcloud auth print-access-token)"
    url="https://cloudbilling.googleapis.com/v1/services/6F81-5844-456A/skus?pageSize=5000"
    curl -fsS -H "Authorization: Bearer $tok" -H "X-Goog-User-Project: $PROJECT" "$url" | python3 -c '
import json, sys
region = sys.argv[1]
want = {"E2 Instance Core": "core", "E2 Instance Ram": "ram", "Spot Preemptible E2 Instance Core": "spot_core",
        "Spot Preemptible E2 Instance Ram": "spot_ram", "Balanced PD Capacity": "pd"}
p = {}
for s in json.load(sys.stdin).get("skus", []):
    if region not in s.get("serviceRegions", []):
        continue
    for name, key in want.items():
        if s["description"].startswith(name) and key not in p:
            r = s["pricingInfo"][0]["pricingExpression"]["tieredRates"][-1]["unitPrice"]
            p[key] = int(r.get("units", 0)) + r.get("nanos", 0) / 1e9
if {"core", "ram"} <= p.keys():
    od = 4 * p["core"] + 16 * p["ram"]
    print(f"    e2-standard-4 on-demand: ${od:.4f}/giờ  → 3 node: ${3*od:.3f}/giờ, ${3*od*730:.0f}/tháng nếu chạy 24/7")
if {"spot_core", "spot_ram"} <= p.keys():
    sp = 4 * p["spot_core"] + 16 * p["spot_ram"]
    print(f"    e2-standard-4 spot     : ${sp:.4f}/giờ")
if "pd" in p:
    pd = p["pd"]
    print(f"    pd-balanced            : ${pd:.4f}/GB-tháng → 250 GB ≈ ${250*pd:.0f}/tháng")
if not p:
    print("    không tìm thấy SKU — bật API: gcloud services enable cloudbilling.googleapis.com")
' "$REGION"
    ;;
cost)
    step "VM đang chạy"
    "${G[@]}" compute instances list --format='table(name,zone.basename(),machineType.basename(),scheduling.provisioningModel,status)'
    step "đĩa"
    "${G[@]}" compute disks list --format='table(name,zone.basename(),type.basename(),sizeGb,users.len():label=ATTACHED)'
    "${G[@]}" compute disks list --format='value(sizeGb)' | awk '{s+=$1} END {printf "    tổng %d GB ≈ $%.0f/tháng (pd-balanced ~$0.10/GB)\n", s, s*0.10}'
    info "Giá VM tra ở https://cloud.google.com/products/calculator — giá trong Doc/GCP.md là ước tính"
    ;;
destroy)
    warn "XÓA toàn bộ cluster + dữ liệu trên GCP. Gõ tên project ($PROJECT) để xác nhận:"
    read -r confirm; [ "$confirm" = "$PROJECT" ] || die "hủy"
    "${G[@]}" container clusters get-credentials "$CLUSTER_NAME" --zone "$ZONE" 2>/dev/null && {
        step "xóa namespace → PVC → CSI xóa Persistent Disk (xóa cluster trước sẽ để lại đĩa mồ côi vẫn tính tiền)"
        kubectl delete namespace smart-money monitoring spark-operator --wait=true --timeout=15m || true
    }
    terraform -chdir="$TF_DIR" destroy
    step "soát đĩa mồ côi (không gắn VM nào)"
    "${G[@]}" compute disks list --filter='-users:*' --format='table(name,zone.basename(),sizeGb)'
    info "còn đĩa nào ở trên → gcloud compute disks delete <tên> --zone <zone>"
    ;;
*)
    usage
    ;;
esac
