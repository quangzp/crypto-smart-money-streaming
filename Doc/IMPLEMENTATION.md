# Những gì đã thực hiện

> Phạm vi: **hạ tầng K8s đầy đủ** cho môi trường staging (kind multi-node) + cấu hình prod (GKE).
> Code ứng dụng (poller, Spark job, Metrics API, dashboard) vẫn do các owner làm theo `tasks/plan.md`.
> Trạng thái: **đã viết xong, kiểm chứng từng phần — CHƯA chạy `cluster-up.sh` end-to-end** (xem §5).

## 1. Quyết định đã chốt

| # | Quyết định | Lý do |
|---|---|---|
| D1 | Sản phẩm: **CryptoQuant-lite cho ETH** (Exchange Netflow/Reserve, Whale Ratio, Fund Flow Ratio, giá/funding/OI) | Tái dùng simulator + nhãn ví ETH đã có; BTC cần mô hình UTXO, phải viết lại |
| D2 | Kiến trúc **Lambda** | Batch tính lại số chính thức (restatement), speed layer cho số tạm thời realtime |
| D3 | **HDFS** là lưu trữ chính, **MinIO** chuyển sang backup/archive | Khớp chương 2–3; rename nguyên tử cho checkpoint; MinIO làm "offsite" cho diễn tập DR |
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
| Version | `infra/versions.env` | Nguồn duy nhất cho 13 chart, 4 image tự build, tarball Apache + checksum |
| Cluster | `infra/kind/staging.yaml` | kind 1+3 node, nhãn zone, NodePort ra host, containerd → registry mirror |
| Image | `infra/images/{hadoop,hive-metastore,spark,airflow}/` | Hadoop 3.3.6 (arm64+amd64, JMX exporter, rack-awareness script), HMS 3.1.3, Spark 3.5.9 (Python 3.12 + Delta/Kafka/Cassandra/GraphFrames), Airflow 3.2.2 + DAG |
| Helm | `infra/helm/<chart>/values{,-staging,-prod}.yaml` | Kafka, ZooKeeper, Cassandra, Redis, Postgres, MinIO, spark-operator, Airflow, kube-prometheus-stack, Loki, Alloy, kafka-exporter, metrics-server |
| Kustomize | `infra/k8s/cluster/` | Namespace (Pod Security Admission) + PriorityClass |
| | `infra/k8s/base/` | HDFS HA (2 NN + ZKFC, 3 JN, 3 DN), Hive Metastore ×2, RBAC, LimitRange, PodMonitor + PrometheusRule, Job: topic Kafka / cây thư mục HDFS / schema HMS |
| | `infra/k8s/overlays/{staging,prod}/` | Registry image, ResourceQuota, tài nguyên + storageClass prod |
| Script | `scripts/cluster-up.sh` | Dựng toàn bộ theo đợt phụ thuộc, idempotent (`staging` mặc định, `prod`) |
| | `scripts/build-images.sh` | Tải tarball trên host (kiểm checksum) → build → push; multi-arch cho prod |
| | `scripts/lib/{common,kind,secrets}.sh` | helm/kustomize helper, registry + mirror, kích thước node, Secret ngẫu nhiên |
| DAG | `platform/dags/infra_smoke.py` | Airflow → SparkApplication (SparkPi) |

## 3. Đã kiểm chứng trên máy (Mac M-series, Docker 20 GB)

- [x] Build + push 4 image vào registry cục bộ (`localhost:5001`); Hadoop/HMS/Spark/Airflow đều chạy arm64
- [x] kind 4 node lên Ready; worker allocatable ≈ 6 GiB / 2.5 CPU; cgroup `kubepods` giới hạn 6 GiB
- [x] Pull-through cache: image tải từ Internet 1 lần cho cả 4 node
- [x] `kubectl kustomize` render được cả staging lẫn prod
- [ ] Image Spark bản sửa `setuptools` (fix distutils) — build lại bị gián đoạn bởi sự cố đĩa
- [ ] `cluster-up.sh` end-to-end, smoke test từng thành phần

## 4. Sự cố gặp phải → cách xử lý (nguyên liệu Lessons Learned)

| Vấn đề | Nguyên nhân | Xử lý |
|---|---|---|
| `apache/hadoop` không chạy trên Apple Silicon | Image chính thức chỉ có amd64 | Tự build Hadoop đa kiến trúc từ tarball |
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
2. Build lại image Spark, chạy `./scripts/cluster-up.sh`, viết `scripts/smoke-test.sh` (Delta trên HDFS, bảng bucketed qua HMS, Kafka, Cassandra, GraphFrames, MLlib, DAG Airflow).
3. Diễn tập kill node (`docker stop smart-money-worker2`) → ghi số đo HA.
4. Cập nhật `docs/design/` (architecture, infra-ram, versions.md), `README.md`, `tasks/todo.md`; wrapper `.ps1` cho Windows (WSL).

## 6. Cách chạy (khi máy đủ tài nguyên)

```bash
brew install kind helm            # kubectl, docker có sẵn
./scripts/cluster-up.sh           # staging: dựng cluster + build image + deploy (~15 phút lần đầu)
./scripts/cluster-down.sh         # xóa cluster
```

Endpoint staging: Grafana `localhost:30300` · Airflow `localhost:30880` · MinIO `localhost:31001` · Cassandra `localhost:30942`.
