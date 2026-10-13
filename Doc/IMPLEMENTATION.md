# Những gì đã thực hiện

> Phạm vi: **hạ tầng K8s đầy đủ** cho môi trường staging (kind multi-node) + cấu hình prod (GKE).
> Code ứng dụng (poller, Spark job, Metrics API, dashboard) vẫn do các owner làm theo `tasks/plan.md`.
> Trạng thái: **đã viết xong, kiểm chứng từng phần — CHƯA chạy `cluster-up.sh` end-to-end** (xem §5).

## 1. Quyết định đã chốt

| # | Quyết định | Lý do |
|---|---|---|
| D1 | Sản phẩm: **CryptoQuant-lite cho ETH** (Exchange Netflow/Reserve, Whale Ratio, Fund Flow Ratio, giá/funding/OI) | Tái dùng simulator + nhãn ví ETH đã có; BTC cần mô hình UTXO, phải viết lại |
| D2 | Kiến trúc **Lambda** | Batch tính lại số chính thức (restatement), speed layer cho số tạm thời realtime |
| D3 | **MinIO distributed** (4 node, EC:2) là lưu trữ chính lakehouse, Spark đọc/ghi qua **S3A** (sửa 13/10, xem §9) | "HDFS hoặc tương đương" với ít thành phần hơn nhiều; tự heal; versioning cho khôi phục lỗi người |
| D4 | **Cassandra** thay Postgres làm serving | Đề bắt buộc NoSQL; Postgres chỉ còn là metadata DB (Hive, Airflow) |
| D5 | Thêm **Hive Metastore 3.1.3** | Delta không hỗ trợ `bucketBy` → cần catalog cho bảng Parquet bucketed |
| D6 | Thêm **Airflow 3.2** (KubernetesExecutor) | Batch layer cần lập lịch + phụ thuộc (bronze → silver → gold → MLlib) |
| D7 | **Multi-node**: 1 control-plane + 3 worker, mỗi worker 1 zone, RF=3 mọi tầng | Replication/quorum chỉ có nghĩa khi ≥ 3 failure domain |
| D8 | 3 môi trường: dev (compose) · staging (kind) · prod (GKE, chưa kiểm chứng) | Yêu cầu "file cấu hình theo môi trường" |
| D9 | MLlib + GraphFrames đưa vào phạm vi | Yêu cầu Spark mục 6 (trước đó nằm trong "Not Doing") |

Chưa chốt: MVRV/SOPR theo cohort; chọn cloud cho prod (GCP $300/90 ngày vs AWS $200/6 tháng).

## 2. File đã tạo / sửa

| Nhóm | Đường dẫn | Nội dung |
|---|---|---|
| Version | `infra/versions.env` | Nguồn duy nhất cho 12 chart, image tự build (hạ tầng + ứng dụng), tarball Apache + checksum |
| Cluster | `infra/kind/staging.yaml` | kind 1+3 node, nhãn zone, NodePort ra host, containerd → registry mirror |
| Image | `infra/images/{hive-metastore,spark,spark-jobs,airflow}/` | HMS 3.1.3 (eclipse-temurin:8 + Hadoop client libs 3.3.6 + S3A, JMX exporter), Spark 3.5.9 (Python 3.12 + Delta/Kafka/Cassandra/GraphFrames + hadoop-aws 3.3.4), image job (code smplatform), Airflow 3.2.2 + DAG |
| Helm | `infra/helm/<chart>/values{,-staging,-prod}.yaml` | Kafka, Cassandra, Redis, Postgres, MinIO (distributed 4 node), spark-operator, Airflow, kube-prometheus-stack, Loki, Alloy, kafka-exporter, metrics-server |
| Kustomize | `infra/k8s/cluster/` | Namespace (Pod Security Admission) + PriorityClass |
| | `infra/k8s/base/` | Hive Metastore ×2 (warehouse `s3a://lakehouse/warehouse`), RBAC, LimitRange, PodMonitor + PrometheusRule, Job: topic Kafka / `minio-setup` (bucket, versioning, ILM, user `lakehouse`) / schema HMS |
| | `infra/k8s/overlays/{staging,prod}/` | Registry image, ResourceQuota, tài nguyên + storageClass prod |
| Script | `scripts/cluster-up.sh` | Dựng toàn bộ theo đợt phụ thuộc, idempotent (`staging` mặc định, `prod`) |
| | `scripts/build-images.sh` | Tải tarball trên host (kiểm checksum) → build → push; multi-arch cho prod |
| | `scripts/lib/{common,kind,secrets}.sh` | helm/kustomize helper, registry + mirror, kích thước node, Secret ngẫu nhiên |
| DAG | `platform/dags/infra_smoke.py` | Airflow → SparkApplication (SparkPi) |

## 3. Đã kiểm chứng trên máy (Mac M-series, Docker 20 GB)

- [x] Build + push image vào registry cục bộ (`localhost:5001`); HMS/Spark/Airflow đều chạy arm64
- [x] kind 4 node lên Ready; worker allocatable ≈ 6 GiB / 2.5 CPU; cgroup `kubepods` giới hạn 6 GiB
- [x] Pull-through cache: image tải từ Internet 1 lần cho cả 4 node
- [x] `kubectl kustomize` render được cả staging lẫn prod
- [ ] Image Spark bản sửa `setuptools` (fix distutils) — build lại bị gián đoạn bởi sự cố đĩa
- [ ] `cluster-up.sh` end-to-end, smoke test từng thành phần

## 4. Sự cố gặp phải → cách xử lý (nguyên liệu Lessons Learned)

| Vấn đề | Nguyên nhân | Xử lý |
|---|---|---|
| Image Hadoop chính thức không chạy trên Apple Silicon | Chỉ có amd64 | Tự build từ tarball; nay chỉ còn lấy thư viện client cho HMS (§9) |
| Build Docker không tải được archive.apache.org | Mạng chỉ tới host đó qua IPv6, Docker chỉ có IPv4 | Tải tarball trên host, đưa vào build bằng BuildKit named context |
| archive.apache.org ~180 KB/s | Server bị giới hạn băng thông | Ưu tiên dlcdn + mirror Huawei, luôn kiểm SHA chính thức; Spark 3.5.7 → 3.5.9 (có trên CDN) |
| `pyspark.ml` lỗi `No module named distutils` | Python 3.12 bỏ distutils (PEP 632) | Cài `setuptools` (shim distutils) trong image Spark |
| HMS 4.x không dùng được với Spark 3.5 | HMS 4 bỏ Thrift API cũ (`get_table`) | Dùng HMS 3.1.3 + thay guava-19 bằng guava-27 |
| `hosts.toml` của containerd rỗng | `docker exec` thiếu `-i` nên heredoc không vào stdin | Thêm `-i` |
| kustomize đổi tên object Namespace | Namespace transformer áp cả lên Namespace | Tách `infra/k8s/cluster/` áp riêng |
| kind node "thấy" toàn bộ RAM host | kind không chia tài nguyên | `systemReserved` cho từng worker → allocatable thật |
| **Ổ đĩa còn 179 MB** | Docker 20 GB + app sẵn có (Sourcetree, Java, Chrome, Postman…) → macOS swap 45 GB ghi đầy đĩa | Tắt Docker, xóa cache tải (đĩa về 13 GB). Cần chọn: đóng app nặng / bản staging-lite ~12 GB / chuyển staging lên cloud |

## 5. Việc còn lại

1. Chọn phương án tài nguyên (§4 dòng cuối); khuyến nghị hạ Docker Desktop xuống 12 GB trước khi mở lại.
2. Build lại image Spark, chạy `./scripts/cluster-up.sh`, viết `scripts/smoke-test.sh` (Delta trên MinIO/S3A, bảng bucketed qua HMS, Kafka, Cassandra, GraphFrames, MLlib, DAG Airflow).
3. Diễn tập kill node (`docker stop smart-money-worker2`) → ghi số đo HA.
4. Cập nhật `docs/design/` (architecture, infra-ram, versions.md), `README.md`, `tasks/todo.md`; wrapper `.ps1` cho Windows (WSL).

## 6. Cách chạy (khi máy đủ tài nguyên)

```bash
brew install kind helm            # kubectl, docker có sẵn
./scripts/cluster-up.sh           # staging: dựng cluster + build image + deploy (~15 phút lần đầu)
./scripts/cluster-down.sh         # xóa cluster
```

Endpoint staging: Grafana `localhost:30300` · Airflow `localhost:30880` · MinIO `localhost:31001` · Cassandra `localhost:30942`.

## 7. Cập nhật 13/10/2026 — chuyển prod lên Google Cloud + diễn tập lỗi

**Lần chạy staging 11/10:** cụm lên được monitoring, spark-operator, Kafka (một phần) rồi tắc: host swap
~35 GB + Postman ~200% CPU → I/O VM chậm → etcd "apply request took too long" → scheduler/controller-manager restart
9 lần, probe timeout. Đã tạm dừng 4 node (`docker start smart-money-*` để bật lại). Bài học: thêm watchdog
`scripts/resource-guard.sh`, retry cho `helm_up`, khởi động theo đợt.

**Đã viết (chưa chạy trên cloud — cần tài khoản GCP của bạn):**

| Nhóm | File |
|---|---|
| Terraform (validate OK) | `infra/gcp/terraform/` — GKE zonal, pool `data` 3 zone, pool `batch-spot` 0→N, Artifact Registry, SA tối thiểu quyền, budget |
| Build trên cloud | `infra/gcp/cloudbuild.yaml`, `.gcloudignore`; `build-images.sh` thêm `FETCH_ONLY/SKIP_FETCH`, sha portable |
| Vòng đời | `scripts/gcp.sh` preflight · price · infra · build · deploy · pause · resume · cost · destroy |
| Cấu hình prod | `values-prod.yaml` + `overlays/prod` định cỡ lại cho $300 (pd-balanced ~250 GB thay SSD 1,3 TB); registry dạng placeholder |
| Diễn tập lỗi | `scripts/drills/01..11` + `run-all.sh`, `infra/k8s/drills/` (job exactly-once), topic `infra.drill.v1`, `infra.drill.eo.v1` |

Công cụ đã cài: gcloud 587.0.0 + gke-gcloud-auth-plugin, Terraform 1.16.5. Hướng dẫn: [GCP.md](GCP.md), [drills/](drills/README.md).

## 8. Cập nhật 13/10/2026 — hệ thống ETH kiểu CryptoQuant + làm việc nhóm

- **Nhóm:** `infra/team/members.yaml` (gitignored) → Terraform IAM (`team.tf`) + `scripts/team.sh` (namespace `dev-<name>`);
  Terraform state trên GCS (`gcp.sh state`). Chi tiết: [GCP.md §4](GCP.md).
- **Hệ thống phân tích ETH:** poller + market poller → Kafka → Spark stream (7 query) → Cassandra/Delta → batch
  (restate, MLlib, GraphFrames) → Metrics API (3 replica, Redis Sentinel) → frontend React. Chi tiết + kết quả kiểm
  chứng: [APP.md](APP.md). Spark batch khớp tuyệt đối bản tham chiếu Python (max |Δ| = 0).
- **Sửa lỗi có sẵn:** `smplatform/contracts/__init__.py` import sai module (`contracts.transfer`) → test platform hỏng
  từ bước collect; `simulator/tests/` thiếu `__init__.py` → test_server/test_determinism không chạy. Sau khi sửa lộ ra
  **7 test simulator fail sẵn** (control plane, pagination, clock, CHECK token) — đã tạo task riêng, chưa sửa.
- **Bổ sung simulator (tương thích ngược):** `seeding/market.py` (dữ liệu demo 60 ngày), env `SIM_SPEED`/`SIM_START_AT`.

## 9. Cập nhật 13/10/2026 — MinIO thành lưu trữ chính, bỏ HDFS + ZooKeeper

**Quyết định (cả nhóm):** lakehouse chuyển từ HDFS HA sang **MinIO distributed** (bitnami/minio 17.0.21, MinIO
2025.7.23, 4 pod × 1 drive → EC:2). Spark chỉ làm compute, đọc/ghi qua S3A. ZooKeeper bỏ theo vì người dùng duy nhất
là ZKFC của HDFS HA (Kafka 4.0 chạy KRaft). Lý do và đánh đổi: [ARCHITECTURE.md §8](ARCHITECTURE.md).

| Yêu cầu môn học | Trước | Nay |
|---|---|---|
| HDFS hoặc tương đương | HDFS: replication 3, NameNode HA | MinIO: object storage S3-compatible phân tán 4 node, erasure coding EC:2 (thay replication 3), tự heal |
| Partition / bucketing | Delta `partitionBy` + Hive `bucketBy` trên HDFS | Giữ nguyên, warehouse trên `s3a://lakehouse/warehouse` |
| Backup / khôi phục | Snapshot HDFS → MinIO | Delta time travel (`RESTORE … VERSION AS OF`) + MinIO object versioning; Cassandra snapshot → bucket `cassandra-backup` |

**Thay đổi phần mình:** drill 03/04/07/10 viết lại cho MinIO (mất 1 pod, thay drive + heal, mất write quorum + stream
phục hồi exactly-once, khôi phục bảng gold bị ghi đè/xóa nhầm); drill 08/11 bỏ phụ thuộc pod HDFS; tài liệu `Doc/`,
`docs/design/versions.md`.

**Bài học (Lessons Learned):**
- Object storage không có rename nguyên tử → Delta trên S3A (`S3SingleDriverLogStore`) chỉ đúng khi **1 writer/bảng**;
  thiết kế job để mỗi bảng có đúng 1 chủ sở hữu, DAG chạy tuần tự. Ghi đồng thời nhiều cluster cần log store kiểu DynamoDB.
- Checkpoint Structured Streaming trên MinIO đúng nhờ nhất quán mạnh (read-after-write, list-after-write); rename
  = copy + delete nên commit checkpoint chậm hơn HDFS một chút.
- Erasure coding/replication không chống được lỗi người (lệnh xóa áp lên mọi shard) → cần versioning + time travel (drill 10).
- 4 pod trên 3 zone rải 2-1-1: mất zone chứa 2 pod = mất write quorum (lakehouse chỉ đọc) — drill 07 đo hành vi này.
