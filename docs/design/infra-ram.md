# Infra & RAM Verification — T1.4

> AC T1.4 (`tasks/plan.md`): pod tất cả services Ready · tạo topic `transfers.v1` + `transfers.v1.dlq` · ghi RAM thực tế vào doc. Trạng thái: **ĐẠT** (2026-09-28).

## 1. Cách dựng (chỉ cần Docker + 2 CLI)

```powershell
# Windows: winget install -e Kubernetes.kind Helm.Helm
# macOS:   brew install kind helm kubernetes-cli
# Linux:   tải binary từ github.com/kubernetes-sigs/kind + get.helm.sh
.\scripts\cluster-up.ps1     # tạo cluster + deploy toàn bộ + topics + smoke test (idempotent)
.\scripts\cluster-down.ps1   # xóa cluster, trả RAM
```

Ai chỉ cần chạy luồng data (dev/test) thì **không cần K8s**: dùng `docker-compose.dev.yml`. Cluster chỉ bật khi làm task platform (B/C/D) hoặc sát checkpoint/demo.

## 2. Version pin (seed cho `versions.md` — T1.7 freeze chính thức)

| Thành phần | Version |
|---|---|
| kind | v0.33.0 |
| Node image | `kindest/node:v1.34.0` |
| helm | v4.3.0 |
| kubectl | v1.30.2 (kèm Docker Desktop) |
| Docker | 27.2.0 (Docker Desktop, WSL2) |
| chart `bitnami/kafka` | 32.4.3 → Kafka **4.0.0** (KRaft combined, 1 node) |
| chart `bitnami/minio` | 17.0.21 → MinIO **2025.7.23** (+ console 2.0.2) |
| chart `bitnami/postgresql` | 16.4.14 → PostgreSQL **17.4.0** |
| chart `metrics-server` | 3.14.0 → v0.9.0 |
| StorageClass | `standard` (rancher.io/local-path, ship sẵn trong kind ≥0.33) |

**Quyết định images:** từ 28/08/2025 catalog Bitnami công khai bị thu hẹp (bitnami/containers#83267). Toàn bộ images pin về **`bitnamilegacy`** (frozen, tái lập được — đúng tinh thần infra freeze):

| Image | Tag |
|---|---|
| `bitnamilegacy/kafka` | `4.0.0-debian-12-r10` |
| `bitnamilegacy/minio` | `2025.7.23-debian-12-r3` |
| `bitnamilegacy/minio-client` | `2025.7.21-debian-12-r2` |
| `bitnamilegacy/minio-object-browser` | `2.0.2-debian-12-r3` |
| `bitnamilegacy/postgresql` | `17.4.0-debian-12-r2` |

Chart mới bắt buộc `global.security.allowInsecureImages: true` khi dùng image ngoài catalog chuẩn (đã set trong cả 3 values). Chart postgres dùng bản 16.4.14 (pre-freeze) vì chart 18.x pair với PG 18.6 (post-freeze, không có trong legacy).

## 3. Layout sau deploy

- Namespace `smart-money`: `kafka-controller-0` (KRaft, PLAINTEXT), `minio` + `minio-console`, `postgresql-0`; namespace `metrics-server`.
- ResourceQuota `smart-money-quota`: requests 3 CPU / 6Gi · limits 6 CPU / 9Gi · 40 pods · 12 PVC · 6 NodePort. LimitRange default: req 100m/128Mi, lim 1/1Gi.
- Buckets MinIO: `bronze`, `silver`, `gold` (tự tạo lúc install).
- Topics: `transfers.v1` (3 partition, RF1) · `transfers.v1.dlq` (1 partition, RF1) — tạo idempotent bằng Job `kafka-topics-init`.
  > **Cập nhật 2026-09-30 (AD7):** `transfers.v1` nâng **3 → 12 partition** (trần parallelism cho HPA/dynamic allocation) khi cấu hình lại topics cho lần chạy production đầu (T2.1); RF giữ 1 trên single-node. Số đo RAM trong mục 4 là tại thời điểm T1.4, giữ nguyên làm mốc lịch sử; 12 partition không đổi RAM broker, chỉ tăng metadata + số consumer group channel.
- NodePort ra ngoài host (qua `extraPortMappings` trong kind-config): MinIO `localhost:31000`, Postgres `localhost:31432`. Kafka external access (31092) **đã bỏ** từ kiến trúc v2: poller ingestion chạy trong cluster, mock Data API của Bài 1 chạy trên host — chiều pod→host giải quyết bằng k3d `host.k3d.internal` / CoreDNS rewrite (chốt ở T2.1).
- In-cluster endpoints: `kafka:9092` · `minio:9000` · `postgresql:5432` (db `smart_money`, user `smart_money` — creds dev, secret thật ở T3.6).

## 4. RAM thực tế (đo 2026-09-28, cluster idle)

Máy đo: 23.7 GB RAM tổng · 8 logical CPU · Windows + Docker Desktop (WSL2 VM cap 12.4 GB ≈ 50% host).

**Trong node (kubectl top, workset):**

| Pod | RAM |
|---|---|
| kafka-controller-0 (idle, heap max 1G) | 335 Mi (sẽ tăng về ~1.5–2 GB khi load do heap -Xmx1024m + off-heap) |
| minio | 84 Mi |
| postgresql-0 | 33 Mi |
| minio-console | 17 Mi |
| kube-system (apiserver, etcd, controller, scheduler, coredns, proxy, kindnet) | ~470 Mi |
| **Tổng node** | **~1.6 GiB** (docker stats container kind: 1.57 GiB) |

**Requests/limits đã đặt (quota `Used`):** requests 550m CPU / 2176Mi · limits 2150m CPU / 4288Mi.

## 5. Verdict + kế hoạch dung lượng

- Stack stateful idle ≈ **1.6 GiB**; dự kiến khi replay load (heap Kafka đầy + Spark local/executors sau này) ≈ **4–6 GiB** trong VM.
- Docker Desktop VM cap 11.55 GiB → **đủ dư địa cho cả Spark batch/benchmark** mà không chạm trần; máy ≥16 GB RAM là đủ (khuyến nghị đóng app nặng khi chạy load test 100x ở T3.5).
- Máy 8 GB: không đủ cho K8s + Spark; dùng `docker-compose.dev.yml` cho luồng data là chính — đúng như phân công "chỉ owner D + B/C sát CP cần bật cluster".

## 6. Ghi chú vận hành

- Kill-pod/restart giữa các lần `cluster-up` là an toàn (script idempotent: kind create skip nếu có, `helm upgrade --install`, Job topics `--if-not-exists`).
- Smoke test sau deploy: produce + consume 1 message vào `transfers.v1` trong pod kafka (script step cuối). Lưu ý: `kafka-console-consumer` với `--timeout-ms` + group protocol mới của Kafka 4 (KIP-848) cần group coordinator khởi động ~vài chục giây → smoke dùng `--partition 0 --offset earliest` cho deterministic.
- MinIO console (dev): `kubectl port-forward -n smart-money svc/minio-console 9090:9090` → http://127.0.0.1:9090 (minioadmin/minioadmin).
- Kết nối từ host: `localhost:31000` (MinIO S3 API), `localhost:31432` (Postgres).
