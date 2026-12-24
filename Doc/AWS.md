# Triển khai PROD trên AWS EKS (Free plan — credit $100)

## 1. Thiết kế cho vừa $100 credit

| Thành phần | Lựa chọn | Lý do |
|---|---|---|
| Cluster | EKS `1.35` tại `ap-southeast-2`, `withOIDC: true` | Hỗ trợ IRSA cho EBS CSI; control plane tính **$0.10/giờ** liên tục khi cluster tồn tại |
| Node dữ liệu | `data-a`, `data-b`, `data-c`: 6 × `m7i-flex.large` (2 vCPU / 8 GB), **1 nodegroup 2 máy mỗi AZ** (Free plan chặn `m6i.xlarge`) | 3 failure domain thật cho Kafka/Cassandra (RF=3), MinIO (EC:2); EBS zonal gắn lại đúng node sau `pause`/`resume` |
| Node batch | `batch-spot`: Spot (`m7i-flex.large`), `0 → 3`, taint `smart-money.io/spot` | Khớp toleration trong `platform/dags/spark/batch_job.yaml` cho job Spark batch |
| Mạng | Public subnet (`privateNetworking: false`), **tắt NAT Gateway** | Tránh phí NAT Gateway (~$0.045/giờ + phí dữ liệu); API server mở cả public + private |
| Đĩa | `gp3` mặc định (`ebs.csi.aws.com`, `WaitForFirstConsumer`, mã hóa, tag `project=smart-money`) | Tổng PV ~250 GB + 40 GB boot mỗi node |
| Image | **AWS CodeBuild** (x86, 7 GB RAM) → **Amazon ECR** (7 repo, lifecycle giữ 3 image) | Máy cá nhân không phải build; chỉ tính tiền theo phút build; cùng region `ap-southeast-2` |
| Log/metric | Loki + Prometheus + Grafana + Alloy trong cluster; addon `metrics-server` | HPA của `metrics-api` cần `metrics-server` (GKE có sẵn, EKS phải cài addon) |
| Truy cập UI | `kubectl port-forward` (không LoadBalancer/NodePort) | Không tốn phí ALB/NLB và IP công cộng |

### Ước tính chi phí (`ap-southeast-2` — kiểm tra lại AWS Pricing trước khi chạy)

| Hạng mục | Đơn giá ước tính | Khi bật (làm việc) | Khi `pause` |
|---|---|---|---|
| EKS control plane | $0.10/giờ *(cố định)* | ~$2.40/ngày | ~$2.40/ngày |
| 6 × `m7i-flex.large` On-Demand | ~$0.72/giờ ($0.1197/máy, AWS Pricing) | ~$0.70–0.72/giờ | $0 |
| `batch-spot` (0 → 3 Spot) | ~$0.07–0.12/giờ mỗi máy *(ước tính theo giá Spot)* | $0 khi `desired=0` | $0 |
| EBS `gp3` (~250 GB PV + root) | ~$0.096/GB-tháng *(ước tính)* | ~$38/tháng | ~$24/tháng *(chỉ còn PV)* |

**Nguyên tắc:** **luôn `aws.sh pause` khi không làm việc** (tắt EC2, chỉ còn tiền đĩa + control plane $0.10/giờ) và **`aws.sh destroy` ngay khi xong đợt lấy số liệu / demo** để ngắt $2.40/ngày của control plane.

## 2. Việc BẠN phải tự làm (trên AWS Console / máy cá nhân)

1. Tạo tài khoản AWS **Free plan** (có sẵn **$100 credit** dùng chung toàn account) và tạo project **"Crypto"** trên AWS Console.
   - **KHÔNG bao giờ gia nhập AWS Organizations** — credit Free plan sẽ mất hiệu lực / tự nâng lên Paid plan.
   - Nếu Free plan từ chối một dịch vụ hoặc instance và AWS yêu cầu nâng lên **Paid plan**: hãy đặt **Spend Limit** cho project trong AWS Settings ngay để tự dừng khi chạm trần ngân sách.
2. Cài `aws` CLI và `eksctl` trên Windows (PowerShell), cùng với `kubectl`, `helm`, `docker`:
   ```powershell
   winget install Amazon.AWSCLI
   winget install eksctl.eksctl
   ```
3. Tạo thông tin đăng nhập (IAM user/access key có quyền EKS, EC2, VPC, IAM, ECR, Service Quotas) và tự nhập qua `aws configure` (region `ap-southeast-2`), **hoặc** dùng tính năng **"Connect your AI coding agent"** (`aws login`) trên AWS Console. Tuyệt đối không đưa key, email hay account ID vào git.
4. Kiểm tra và xin tăng **Service Quotas** tại `ap-southeast-2` (tài khoản mới thường mặc định 5 vCPU):
   - `L-1216C47A` (*Running On-Demand Standard instances*): cần tối thiểu **12 vCPU** (6 × `m7i-flex.large`).
   - `L-34B43A08` (*All Standard Spot Instance Requests*): cần tối thiểu **6 vCPU** (3 máy `batch-spot`).
5. Kích hoạt Cost Allocation Tag `project` 1 lần trong **Billing and Cost Management → Cost Allocation Tags** để xem chi phí theo `project = smart-money` trên Cost Explorer.

## 3. Các bước triển khai

```bash
./scripts/aws.sh preflight   # kiểm tra account, ARN, quota vCPU, công cụ cục bộ
./scripts/aws.sh infra       # tạo EKS cluster + áp StorageClass gp3 (~15–20 phút)
./scripts/aws.sh ecr         # tạo 7 ECR repo + lifecycle giữ 3 image
./scripts/aws.sh build       # đưa mã nguồn lên S3 riêng, CodeBuild build + push 7 image (không cần Docker Desktop chạy)
./scripts/aws.sh deploy      # update-kubeconfig + ./scripts/cluster-up.sh prod (~10–15 phút)
./scripts/smoke-test.sh      # kiểm tra Kafka, MinIO, Cassandra, Redis, Spark, Airflow
```

Truy cập các UI bằng `kubectl port-forward` (xem user/mật khẩu/token bằng `./scripts/credentials.sh`):

```bash
kubectl -n monitoring port-forward svc/kube-prometheus-stack-grafana 3000:80   # http://localhost:3000
kubectl -n smart-money port-forward svc/airflow-api-server 8880:8080           # http://localhost:8880
kubectl -n smart-money port-forward svc/metrics-api 8080:80                    # http://localhost:8080
```

Vận hành hằng ngày và dọn dẹp:

```bash
./scripts/aws.sh pause       # cuối buổi: scale node về 0 (giữ EBS, control plane $0.10/h vẫn chạy)
./scripts/aws.sh resume      # đầu buổi: bật lại 6 node data (2 node/AZ)
./scripts/aws.sh cost        # xem EC2 đang chạy, EBS đang giữ và ước tính chi phí
./scripts/aws.sh destroy     # xong hẳn: xóa namespace (CSI xóa EBS) → xóa cluster → hỏi xóa ECR
```

> Bẫy: xóa cluster **trước** khi xóa PVC sẽ để lại EBS volume mồ côi vẫn tính tiền. `destroy` xóa các namespace trước rồi mới gọi `eksctl delete cluster`, sau đó liệt kê volume còn sót (nếu có) kèm lệnh xóa thủ công.

## 4. Gotchas (lưu ý quan trọng)

- **Free plan có thể từ chối dịch vụ hoặc loại máy:** EKS và CodeBuild chạy được, nhưng EC2 chỉ nhận loại máy Free Tier (`run-instances --dry-run` không phát hiện lỗi này). Xem danh sách: `aws ec2 describe-instance-types --filters Name=free-tier-eligible,Values=true`.
- **Spot có thể bị AWS thu hồi bất cứ lúc nào:** tuyệt đối **không chạy buổi demo trực tiếp trên Spot** — các dịch vụ chính (`Kafka`, `Cassandra`, `MinIO`, `metrics-api`, `stream`) chạy trên `data-a/b/c` On-Demand; `batch-spot` chỉ dùng cho Spark batch (cluster không cài sẵn Cluster Autoscaler nên mặc định `desired=0`, cần chạy batch riêng trên Spot có thể scale tay bằng `eksctl scale nodegroup --cluster smart-money --region ap-southeast-2 --name batch-spot --nodes 1`).
- **Chỉ dùng image x86 (`linux/amd64`):** các node `m7i-flex.large` đều là x86_64; CodeBuild cũng build trên máy x86.
- **`aws.sh build` bỏ qua image đã có tag trên ECR:** sửa code thì tăng tag trong `infra/versions.env`, hoặc chạy `FORCE=1 ./scripts/aws.sh build`. Build lấy cả thay đổi chưa commit trong thư mục làm việc.

- **Không có Cluster Autoscaler:** trên GKE pool `data` tự thêm node (tối đa 2/zone) khi pod Pending; trên EKS bản này giữ cố định 2 node/AZ để vừa $100 và quota vCPU của Free plan. KEDA vẫn scale pod `poller`, nhưng nếu 6 node hết chỗ thì pod mới sẽ **Pending** (ghi nhận được làm số liệu giới hạn) — muốn có node tự tăng phải cài thêm Cluster Autoscaler và nâng `maxSize`.
- **Khóa trong `.env` và R2:** `deploy` tự đọc `.env` và `.env.r2`. Triển khai không dùng khóa: `ENV_FILE=/dev/null BATCH_LAKE=minio ./scripts/aws.sh deploy` (khi đó `rpc-ingester` tự tắt, dữ liệu lấy từ simulator).
- **ResourceQuota prod:** request RAM nâng lên 38 GB vì stream dùng 3 executor 2g. CPU đặt trước đã kín 70–100% mỗi máy: khi stream khởi động lại, nó có thể đẩy pod Airflow sang máy khác (PriorityClass), Airflow tự chạy lại.
- **Chạy batch cần máy Spot:** executor batch cần ~2,1 GB, 6 máy data không còn chỗ. Bật trước khi chạy: `eksctl scale nodegroup --cluster smart-money --region ap-southeast-2 --name batch-spot --nodes 1`; xong đặt lại `--nodes 0`.
- **Simulator chỉ có 60 ngày dữ liệu:** khoảng 15 phút sau deploy là phát hết, `transfers.v1` không tăng nữa. Muốn dữ liệu chạy liên tục thì tạo secret `infura-api-key` và bật `rpc-ingester`.
- **Không tự pause như GKE:** bản GCP có Cloud Scheduler tự pause lúc 1 giờ sáng và budget guard; bản AWS chưa có — nhớ `./scripts/aws.sh pause` cuối buổi (quên một đêm ≈ $6–7).
- **Mở giao diện ra Internet:** `./scripts/aws.sh expose` tạo 6 link HTTPS (`eth`, `grafana`, `airflow`, `spark`, `minio`, `headlamp`) qua CloudFront → NLB (1 Elastic IP) → cổng `edge` (nginx, `infra/aws/edge.yaml`). `http://<IP>` chỉ ra dashboard ETH. Tài khoản `viewer` chỉ xem dùng cho Grafana, Airflow, MinIO, Spark UI; Headlamp dùng token hạn 24 giờ. Xem bằng `./scripts/credentials.sh`. Chạy lại `expose` sau `resume` vì Grafana không giữ tài khoản khi pod tạo lại. Đóng bằng `unexpose`.
- **Giới hạn:** đoạn CloudFront → NLB là HTTP. Mỗi IP được khoảng 10–20 lần đăng nhập/phút; Grafana tự khóa tài khoản bị nhập sai nhiều lần trong ~5 phút.
- **Pause lâu:** mọi node tắt cùng lúc nên PodDisruptionBudget từng giữ node lại ~15 phút; `pause` giờ cordon rồi tự dừng pod.
- **Job Spark ghi parquet phải dùng committer v2** (`batch_job.yaml`): MinIO bật versioning vẫn liệt kê `_temporary` đã xóa, committer v1 lỗi FileNotFound từ lần ghi thứ 2.

## 5. Khác biệt staging (kind) ↔ prod (EKS)

| | staging (kind) | prod (EKS) |
|---|---|---|
| Node | 4 container trên 1 máy | 3 EC2 ở 3 AZ thật (`data-a/b/c`) + `batch-spot` |
| Đĩa | `local-path` (gắn node) | EBS `gp3` zonal, gắn lại được khi node thay thế |
| Image | `localhost:5001` | Amazon ECR (`<account>.dkr.ecr.ap-southeast-2.amazonaws.com`) |
| Metrics | Helm `metrics-server` | EKS addon `metrics-server` |
| Truy cập UI | NodePort `localhost:30xxx` | `kubectl port-forward` |
| Cấu hình | `values-staging.yaml`, `overlays/staging` | `values-prod.yaml`, `overlays/prod`, `infra/aws/` |

Registry trong các file prod ghi placeholder `asia-southeast1-docker.pkg.dev/PROJECT_ID/smart-money`; `cluster-up.sh` tự thay bằng `$REGISTRY` của ECR khi chạy `./scripts/aws.sh deploy`.
