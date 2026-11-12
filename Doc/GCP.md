# Triển khai PROD trên Google Cloud (credit dùng thử $300)

## 1. Thiết kế cho vừa $300 / 90 ngày

| Thành phần | Lựa chọn | Lý do |
|---|---|---|
| Cluster | GKE Standard **zonal** (control-plane ở `asia-southeast1-a`) | Free tier miễn phí quản lý 1 cluster zonal; regional tính ~$0.10/giờ |
| Node dữ liệu | Pool `data`: 3 × e2-standard-4 (4 vCPU / 16 GB), **1 node mỗi zone a/b/c** (`node_locations`) | 3 failure domain thật cho RF=3; drill mất zone có ý nghĩa |
| Node batch | Pool `batch-spot`: Spot, autoscale **0 → N**, taint `smart-money.io/spot` | Spark executor batch rẻ 60–90%; Cluster Autoscaler = bằng chứng Scaling |
| Đĩa | pd-balanced (`standard-rwo`), tổng ~250 GB | SSD cho cả cụm ~1,3 TB ≈ $220/tháng — vượt ngân sách |
| Lakehouse | MinIO distributed trong cluster: 4 pod × 25Gi pd-balanced (EC:2 → ~50Gi dùng được), rải 3 zone | Không tốn tiền GCS cho đường dữ liệu chính; DR offsite thật: `mc mirror` bucket `lakehouse` sang GCS khác region (tùy chọn, tốn credit) |
| Image | Cloud Build (amd64) → Artifact Registry | Không tốn CPU/RAM laptop; free 2.500 build-phút/tháng |
| Log/metric | Loki + Prometheus trong cluster; Cloud Logging chỉ nhận log hệ thống | Cloud Logging tính tiền theo GB |
| Truy cập UI | `kubectl port-forward` (không LoadBalancer/NodePort) | Không tốn IP/LB, không mở cổng ra Internet |

**Chi phí:** chạy `./scripts/gcp.sh price` để lấy đơn giá thật từ Billing Catalog API (con số phụ thuộc region, không ghi cứng ở đây).
Nguyên tắc: **chỉ bật node khi làm việc** (`gcp.sh pause` / `resume`) — khi pause chỉ còn tiền đĩa.

## 2. Việc BẠN phải tự làm (cần thẻ / đăng nhập — Claude không làm thay)

1. Tạo tài khoản dùng thử tại https://cloud.google.com/free (cần thẻ để xác minh, không tự trừ tiền).
2. Tạo project, ghi lại **Project ID**; gắn billing account dùng thử vào project.
3. Đăng nhập CLI trên máy:
   ```bash
   gcloud auth login
   gcloud auth application-default login
   gcloud components install gke-gcloud-auth-plugin
   ```
4. Điền cấu hình: `cp infra/gcp/terraform/terraform.tfvars.example infra/gcp/terraform/terraform.tfvars` rồi sửa `project_id` (+ `billing_account_id` nếu muốn budget cảnh báo email).
5. (Nhóm) điền `infra/team/members.yaml` — xem §4.

> Thời điểm: credit hết hạn sau **90 ngày kể từ lúc đăng ký**. Thuyết trình ở tuần 13–15 → cân nhắc đăng ký sao cho 90 ngày phủ tới buổi demo.

## 3. Các bước triển khai

```bash
./scripts/gcp.sh preflight   # login, billing, quota CPU/đĩa (dùng thử KHÔNG xin tăng quota được)
./scripts/gcp.sh price       # đơn giá thật
./scripts/gcp.sh state       # 1 lần: bucket GCS cho Terraform state
./scripts/gcp.sh infra       # terraform apply (~10 phút) — xem plan, gõ yes
./scripts/team.sh            # namespace dev-<name> cho thành viên (sau khi có cluster)
./scripts/gcp.sh build       # Cloud Build 4 image (~20 phút lần đầu)
./scripts/gcp.sh deploy      # get-credentials + cluster-up.sh prod
./scripts/smoke-test.sh      # kiểm từng thành phần + job Spark tích hợp + DAG Airflow
ENV_NAME=prod ./scripts/drills/run-all.sh   # diễn tập lỗi (Doc/drills/)
./scripts/gcp.sh pause       # xong buổi → tắt VM
```

Quota thiếu (preflight báo THIẾU): sửa `terraform.tfvars` → `data_machine_type = "e2-standard-2"` hoặc `spot_pool_enabled = false`.

## 4. Làm việc nhóm trên 1 project

- **Chỉ chủ project cần thẻ/credit.** Thành viên được cấp quyền bằng Gmail, tự `gcloud auth login`.
- Danh sách thành viên: `cp infra/team/members.example.yaml infra/team/members.yaml` rồi điền `name`/`email`/`role`
  (file thật nằm trong `.gitignore` — email không lên git). Một file dùng cho cả 2 việc:
  - `./scripts/gcp.sh infra` → Terraform cấp IAM: developer = deploy/kubectl + Cloud Build + xem log; viewer = chỉ xem
  - `./scripts/team.sh` → namespace thử nghiệm `dev-<name>` cho từng người (quota 1 CPU / 3 GiB, RoleBinding `edit`)
- **Terraform state dùng chung** trên GCS (`./scripts/gcp.sh state` tạo bucket `<project>-tfstate`, bật versioning):
  có khóa → 2 người không `apply` chồng nhau; ai có quyền cũng chạy được.
- Quy ước: `smart-money` = bản chính (chỉ deploy qua `cluster-up.sh`); thử nghiệm trong `dev-<name>`;
  báo nhóm trước khi chạy drill (giết broker ảnh hưởng mọi người); xong buổi `gcp.sh pause`.
- Hết 90 ngày credit: thành viên khác đăng ký dùng thử, đổi `project_id` → `state` → `infra` → `build` → `deploy`
  (~1 giờ + thời gian nạp lại dữ liệu) — đồng thời là bài diễn tập DR.

## 5. Dọn dẹp (tránh tiền phát sinh sau khi hết đợt)

```bash
./scripts/gcp.sh destroy     # xóa namespace (CSI xóa PD) → terraform destroy → liệt kê đĩa mồ côi
```

Bẫy: xóa cluster **trước** khi xóa PVC sẽ để lại Persistent Disk không gắn VM nào — vẫn bị tính tiền. `destroy` xử lý đúng thứ tự và in danh sách đĩa còn sót.

## 6. Khác biệt staging (kind) ↔ prod (GKE)

| | staging | prod |
|---|---|---|
| Node | 4 container trên 1 máy, zone giả lập | 3 VM ở 3 zone thật + pool Spot |
| Đĩa | local-path (gắn chặt node) | PD zonal, gắn lại được khi VM thay thế |
| Image | `localhost:5001`, arm64 | Artifact Registry, amd64 |
| Node hỏng | `docker stop` | dừng VM / GKE auto-repair tạo lại |
| Truy cập | NodePort `localhost:30xxx` | `kubectl port-forward` |
| Cấu hình | `values-staging.yaml`, `overlays/staging` | `values-prod.yaml`, `overlays/prod`, `infra/gcp/terraform` |

Registry trong file prod ghi dạng placeholder `asia-southeast1-docker.pkg.dev/PROJECT_ID/smart-money`; `cluster-up.sh` thay bằng `$REGISTRY` lúc áp → không lộ project ID trong git.
