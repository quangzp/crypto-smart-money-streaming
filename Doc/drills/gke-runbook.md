# Kịch bản chịu lỗi và mở rộng trên GKE

Mục tiêu một buổi chạy (khoảng 90 phút, tính cả dựng lại):
chứng minh hệ thống vẫn phục vụ khi mất thành phần, và tự thêm pod/node khi tải tăng.
Mọi lệnh chạy từ thư mục gốc repo. Kết quả drill tự ghi vào `Doc/drills/results.md`.

## 0. Chuẩn bị (25–30 phút)

```bash
./scripts/gcp.sh preflight
./scripts/gcp.sh infra
./scripts/gcp.sh build        # Cloud Build, ~10 phút
./scripts/gcp.sh resume
R2_LAKE_URI=s3://smart-money-dev/gke/lake/batch ./scripts/gcp.sh deploy
```

Kiểm trước khi tiêm lỗi:

```bash
kubectl get nodes -L topology.kubernetes.io/zone
kubectl get pods -n smart-money -o wide
kubectl get scaledobject,hpa -n smart-money
```

Đạt khi: mọi pod `Running`/`Completed`, 3 broker Kafka, 3 Cassandra, 4 MinIO, 3 Redis,
2 Hive Metastore, 2 poller; driver `smart-money-stream` đang chạy.
Nếu driver alert-relay kẹt ở "Chờ bảng gold/alerts" thì xoá pod driver đó để operator chạy lại.

Mở Grafana để chụp trong lúc drill (dashboard Compute Resources / Namespace (Pods), KEDA autoscaling: poller):

```bash
kubectl -n monitoring port-forward svc/kube-prometheus-stack-grafana 3000:80
```

## 1. Chịu lỗi

Chạy hết (khoảng 30–40 phút, nghỉ 15 s giữa các drill):

```bash
ENV_NAME=prod ./scripts/drills/run-all.sh
```

Thiếu giờ thì chạy nhóm chính: `ENV_NAME=prod ./scripts/drills/run-all.sh 01 05 06 08 09 10`.
Chạy lẻ một drill: `ENV_NAME=prod ./scripts/drills/run-all.sh 06`.

| # | Lỗi tiêm vào | Kỳ vọng (điều kiện PASS) | Nên chụp/ghi lại |
|---|---|---|---|
| 01 | Kill broker đang làm leader giữa lúc ghi 30.000 bản ghi | Leader chuyển trong vài giây, broker Ready lại, ISR đủ 3, offset tăng ≥ 30.000 | thời gian chuyển leader, số bản ghi |
| 02 | Kill 2/3 broker | Ghi `acks=all` bị **từ chối** (đúng CP, không mất dữ liệu âm thầm); 2 broker lên lại thì ghi được | dòng "ghi bị TỪ CHỐI" |
| 03 | Kill 1/4 pod MinIO trong lúc ghi object mỗi giây | Đọc object cũ OK, vẫn ghi được, object đã ack không sai/thiếu | số ghi OK/lỗi trong cửa sổ mất pod |
| 04 | Xoá trắng drive của `minio-3` | Đọc vẫn khớp checksum; drive mới được heal đủ object | thời gian heal |
| 05 | Cassandra mất 1 rồi 2/3 node | Mất 1: QUORUM vẫn đọc+ghi. Mất 2: QUORUM bị từ chối, ONE vẫn đọc | so sánh QUORUM và ONE |
| 06 | Kill Redis master | Sentinel bầu master mới, `SET` thành công, pod cũ quay lại làm replica | thời gian failover |
| 07 | Mất 2/4 pod MinIO (mất write quorum) | Đọc OK, ghi bị từ chối; khôi phục xong stream đuổi kịp Kafka, không trùng commit | trạng thái stream trước/sau |
| 08 | Tắt nguyên 1 VM (một zone) bằng `gcloud compute instances stop` | Kafka, MinIO, Cassandra QUORUM, Redis đều còn phục vụ (4/4); VM bật lại thì mọi StatefulSet Ready | Grafana lúc node NotReady |
| 09 | Kill driver Spark Streaming giữa job 20.000 bản ghi | Operator chạy driver mới từ checkpoint; tổng = phân biệt = 20.000 (không mất, không trùng) | log `DRILL RESULT` |
| 10 | Ghi đè bảng gold, rồi xoá cả thư mục (kể cả `_delta_log`) | Delta `RESTORE` về bản đúng; `mc undo` khôi phục object, Spark đọc lại đúng số dòng và tổng | thời gian restore |
| 11 | Kill 1/2 Hive Metastore | ≤ 1 lần lỗi trong 15 lần thăm dò Thrift, 2/2 Ready lại | số lần lỗi |

Lưu ý:
- Drill 08 tốn thời gian nhất (chờ StatefulSet Ready lại tới 15 phút). Nên chạy sau cùng nếu sợ hết giờ.
- Nếu một drill FAIL hoặc bị Ctrl-C: chạy `kubectl get pods -n smart-money` và đợi mọi pod Ready rồi mới chạy drill tiếp theo.
  Drill 07 có `trap` tự trả MinIO về 4 replica; nếu vẫn thiếu: `kubectl scale sts minio -n smart-money --replicas=4`.
  Drill 08 bị ngắt giữa chừng: bật lại VM bằng `gcloud compute instances start <tên node> --zone <zone>`.

## 2. Mở rộng (khoảng 15 phút)

Cấu hình đang dùng:
- KEDA đọc `max(poller_lag_blocks)` mỗi 30 s, ngưỡng 100 block mỗi pod, poller từ **2 đến 6** pod.
- Tăng tối đa 2 pod mỗi 60 s; giảm 1 pod mỗi 120 s sau 300 s ổn định.
- Node pool `data`: 1 node mỗi zone, Cluster Autoscaler thêm tới 2 node mỗi zone khi pod Pending.

Mở 3 tab:

```bash
./scripts/demo-keda.sh watch          # tab 1: lag, bản ghi/giây, pod hiện tại/mong muốn
kubectl get nodes -w                  # tab 2: node mới (nếu có)
./scripts/demo-keda.sh load           # tab 3: nguồn còn 2 bản ghi/request + kéo lùi cursor
```

Diễn biến mong đợi:

| Thời điểm | Hiện tượng |
|---|---|
| 0 | `load` restart poller với `PAGE_LIMIT=2`, cursor mọi ví về 0 |
| ~30–60 s | lag vượt 100, ScaledObject `Active=True`, desired 2 → 4 |
| ~2 phút | desired lên 6; pod poller trải sang các node khác |
| nếu thiếu chỗ | pod `Pending` → Cluster Autoscaler thêm node `data` (2–4 phút) |

Thu dọn:

```bash
./scripts/demo-keda.sh reset
```

Sau khi lag về dưới ngưỡng, poller giảm dần về 2 pod (khoảng 5 phút + 2 phút mỗi pod),
node thừa được Autoscaler gỡ sau khoảng 10 phút.

Nên chụp: dashboard "KEDA autoscaling: poller" lúc desired = 6, và `kubectl get nodes` lúc có node mới.

## 3. Kết thúc buổi (bắt buộc)

```bash
./scripts/gcp.sh pause
./scripts/gcp.sh cost
```

Quên thì Cloud Scheduler vẫn tự pause lúc 1h sáng. Hết đợt demo: `./scripts/gcp.sh destroy`.
