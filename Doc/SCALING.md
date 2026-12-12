# Scale hệ thống: thêm node, thêm pod

Số liệu lấy từ cấu hình hiện tại trong `infra/kind`, `infra/k8s/base`, `infra/helm/*/values.yaml` và `infra/gcp/terraform`.

## 1. Ba nhóm thành phần

| Nhóm | Thành phần | Scale thế nào |
|---|---|---|
| **Tự động scale ngang** | `metrics-api`, `poller`, executor Spark | Tự thêm/bớt pod theo tải (§2) |
| **Cố ý chạy 1 bản** | `rpc-ingester`, `alert-relay`, `discord-notifier`, `market-poller`, `simulator` | Không tăng replicas. Muốn mạnh hơn thì tăng CPU/RAM cho pod |
| **Có dữ liệu (stateful)** | Kafka, Cassandra, MinIO, Redis, Spark streaming | Scale được nhưng phải theo quy trình riêng (§5) |

## 2. Phần tự động scale

Chuỗi tự động: **tải tăng → tự thêm pod → hết chỗ trên node → pod Pending → GKE tự thêm node**. Tải giảm thì đi ngược lại.

| Tầng | Cơ chế | Dựa vào | Phạm vi | Cấu hình |
|---|---|---|---|---|
| Pod `metrics-api` | HPA | CPU trung bình > 70% | 3 → 6 pod | `infra/k8s/base/app/metrics-api.yaml` |
| Pod `poller` | **KEDA** | `max(poller_lag_blocks)` từ Prometheus, mỗi 100 block trễ thêm 1 pod | 2 → 6 pod | `ScaledObject` trong `infra/k8s/base/app/ingest.yaml` |
| Executor Spark streaming | Spark dynamic allocation | Số task đang chờ | 1 → 3 executor | `infra/k8s/base/app/stream.yaml` |
| Node pool `data` (GKE) | Cluster Autoscaler | Có pod Pending vì thiếu CPU/RAM | `data_nodes_per_zone` → `data_max_nodes_per_zone` mỗi zone (mặc định 1 → 2, tức 3 → 6 node) | `infra/gcp/terraform` |
| Node pool `batch-spot` (GKE) | Cluster Autoscaler | Pod Spark batch Pending | 0 → `spot_max_nodes` | `infra/gcp/terraform` |

Chi tiết poller trên KEDA:
- Tăng tối đa 2 pod/phút, giảm 1 pod mỗi 2 phút, chờ 5 phút ổn định mới giảm, để không tăng giảm liên tục.
- Prometheus không trả lời 3 lần liền thì giữ 2 pod (`fallback`).
- KEDA giữ quyền đặt số pod, nên manifest không còn `replicas`. `kubectl scale` bằng tay sẽ bị KEDA ghi đè.
- Thêm/bớt pod an toàn nhờ poller tự chia lại ví (§7).
- `poller_lag_blocks` = số block còn phải đọc của ví chậm nhất trong shard, không tính ví đang bị tạm bỏ qua vì 4xx (thêm pod không giúp gì cho ví đó). Vòng poll ngắn hơn `POLL_INTERVAL_S` thì metric chỉ cập nhật cuối vòng (bình thường = 0). Vòng kéo dài hơn `POLL_INTERVAL_S`, tức poller đang không theo kịp, thì metric cập nhật sau mỗi ví để KEDA thấy tồn đọng ngay trong vòng đó. Trước đây metric chỉ tính cuối vòng với head đầu vòng nên luôn ≈ 0, KEDA không bao giờ scale.

**Không tự động scale (cố ý):** Kafka, Cassandra, MinIO, Redis. Thêm pod cho các hệ này phải chia lại dữ liệu (§5), làm tự động dễ mất dữ liệu hoặc làm cluster quá tải lúc đang cao điểm.

**Trên kind (local):** HPA, KEDA và Spark dynamic allocation chạy được. **Không có tự thêm node**, vì kind không có Cluster Autoscaler; hết chỗ thì pod Pending.

KEDA được `scripts/cluster-up.sh` cài trước khi áp manifest (chart `kedacore/keda`, phiên bản `CHART_KEDA` trong `infra/versions.env`).

## 3. Vì sao phải thêm node trước

Kafka, Cassandra và Redis đặt `podAntiAffinityPreset: hard`: **mỗi node chỉ chứa 1 pod của mỗi hệ**. Cluster hiện có 3 node dữ liệu, nên mỗi hệ tối đa 3 pod. Muốn chạy pod Kafka/Cassandra/Redis thứ 4 thì phải có node thứ 4 trước. Nếu chưa có, pod thứ 4 sẽ nằm ở trạng thái Pending mãi.

MinIO và `metrics-api` dùng anti-affinity mềm (`soft`), nên vẫn xếp được nhiều pod lên một node. Nhưng như vậy mất ý nghĩa chịu lỗi.

## 4. Thêm node

### 4.1 Local (kind)

Kind **không thêm được node vào cluster đang chạy**. Phải sửa cấu hình rồi tạo lại cluster:

1. Thêm một worker vào `infra/kind/staging.yaml`, đặt đủ hai nhãn để pod dữ liệu xếp được lên:
   ```yaml
     - role: worker
       image: kindest/node:v1.34.0
       labels:
         topology.kubernetes.io/zone: zone-a
         smart-money.io/pool: data
   ```
2. Xoá cluster rồi tạo lại bằng script của dự án (`scripts/lib/kind.sh` gọi `kind create cluster --config infra/kind/staging.yaml`).
3. **Dữ liệu trong cluster cũ mất hết** (Kafka, Cassandra, MinIO local), vì ổ của kind nằm trong container node. Dữ liệu batch trên R2 không bị ảnh hưởng.

Mỗi node kind là một container Docker trên máy bạn. Thêm node không tăng CPU/RAM thật, chỉ dùng để thử cách hệ thống xếp pod.

### 4.2 Google Cloud (GKE)

Pool `data` rải trên 3 zone, nên **số node luôn tăng theo bội số của 3**:

| `data_nodes_per_zone` | Tổng node | vCPU (e2-standard-4) |
|---|---|---|
| 1 (mặc định) | 3 | 12 |
| 2 | 6 | 24 |

Mặc định pool đã tự scale trong khoảng 1→2 node mỗi zone (§2). Muốn đổi khoảng này hoặc tăng số node tối thiểu:
1. Đặt `data_nodes_per_zone` (tối thiểu) và `data_max_nodes_per_zone` (tối đa) trong `infra/gcp/terraform/terraform.tfvars`. Hai số bằng nhau thì tắt tự scale, chạy cố định.
2. `./scripts/gcp.sh preflight` để kiểm tra quota CPU. Tài khoản dùng thử không xin tăng quota được. Nếu thiếu thì giảm `data_machine_type` hoặc tắt pool Spot.
3. Áp dụng Terraform (`./scripts/gcp.sh infra`).
4. `./scripts/gcp.sh pause` tắt tự scale rồi đưa pool về 0 node. `./scripts/gcp.sh resume` bật lại đúng số node tối thiểu và khoảng tự scale theo hai biến trên.

Pool `batch-spot` tự scale 0→`spot_max_nodes` (Cluster Autoscaler thêm node khi có pod Spark batch bị Pending). Muốn nhiều executor batch hơn thì tăng `spot_max_nodes`.

## 5. Sau khi có node mới

**Pod đang chạy không tự chuyển sang node mới.** Node mới chỉ nhận pod mới tạo. Ổ PD của GKE gắn theo zone, nên pod Kafka/Cassandra/MinIO đang ở zone a sẽ ở lại zone a. Vì vậy phải scale từng hệ một cách chủ động:

| Thành phần | Cách scale | Việc phải làm thêm |
|---|---|---|
| Kafka | Hiện có 3 node vừa là controller vừa là broker. Thêm broker riêng bằng `broker.replicaCount` (đang là 0) trong `infra/helm/kafka/values.yaml`, giữ nguyên 3 controller | Broker mới **không tự nhận partition cũ**. Chạy `kafka-reassign-partitions` để chia lại partition. Có thể tăng partition nhưng không giảm được; tăng `transfers.v1` sẽ làm thay đổi ví nào rơi vào partition nào |
| Cassandra | Tăng `replicaCount` 3→4 | Pod mới tự lấy dữ liệu về. Thêm **từng node một**, chờ trạng thái `UN` rồi chạy `nodetool cleanup` lần lượt trên các node cũ. RF 3 trên 3 node thì node nào cũng giữ toàn bộ dữ liệu; từ node thứ 4 dữ liệu mới chia ra |
| MinIO | **Không sửa `statefulset.replicaCount`** (4 pod × 1 ổ, EC:2) | Chỉ mở rộng bằng cách thêm nguyên một server pool cùng kích thước (thêm 4 pod). Đổi số pod của pool cũ làm hỏng bố cục erasure coding |
| Redis | Tăng `replica.replicaCount` | Chỉ tăng khả năng đọc và chịu lỗi. Ghi luôn đi vào 1 master |
| Spark streaming | Tăng `dynamicAllocation.maxExecutors` (đang 3, mỗi executor 2 core) trong `infra/k8s/base/app/stream.yaml` | Song song tối đa 12 task, vì `transfers.v1` có 12 partition và `SHUFFLE_PARTITIONS` = 12. Quá 6 executor là thừa |
| `poller` | KEDA tự scale 2→6 theo độ trễ. Muốn hơn 6 thì nâng `maxReplicaCount` | Không cần gì thêm: các pod tự chia lại ví (§7) |
| `metrics-api` | HPA tự chạy 3→6 pod theo CPU | Muốn hơn 6 thì nâng `maxReplicas` |

Thứ tự scale tay an toàn: thêm node → scale các hệ dữ liệu (Kafka, Cassandra), mỗi lần một node → nâng trần Spark executor, poller, API nếu cần.

## 6. Bớt node

1. `kubectl drain <node> --ignore-daemonsets --delete-emptydir-data`. PDB chặn drain nếu làm hệ dưới mức tối thiểu (ví dụ `metrics-api` luôn giữ ≥ 2 pod).
2. Với Cassandra: chạy `nodetool decommission` trên pod sẽ bỏ **trước**, rồi mới giảm `replicaCount`.
3. Với Kafka: chuyển hết partition khỏi broker sẽ bỏ (`kafka-reassign-partitions`), rồi mới giảm `broker.replicaCount`.
4. Trên GKE: giảm `data_nodes_per_zone` rồi áp dụng Terraform. Không giảm xuống dưới 1/zone, vì RF 3 cần đủ 3 zone.
5. Spark có `spark.decommission` bật, nên executor trên node bị rút sẽ chuyển dữ liệu shuffle trước khi dừng.

## 7. Poller tự chia shard

**Trước đây:** `SHARD_COUNT` viết cứng trong manifest. Scale poller mà quên sửa biến này:
- Scale xuống 1 pod nhưng `SHARD_COUNT=2` → **một nửa số ví không ai lấy, không báo lỗi**.
- Scale lên 3 pod nhưng `SHARD_COUNT=2` → pod thứ 3 ngồi không.

**Bây giờ:** khi có Redis và không đặt `SHARD_COUNT`, mỗi poller ghi danh vào Redis (`poller:member:<tên pod>`, TTL 30 giây). Đầu mỗi vòng poll, nó đọc danh sách thành viên còn sống, sắp xếp, rồi tự lấy phần ví của mình theo `crc32(ví) % số_pod`.

- Pod mới vào: các pod khác chia lại ví ở vòng kế tiếp (5 giây).
- Pod tắt bình thường (SIGTERM): xoá tên khỏi Redis ngay.
- Pod chết đột ngột: tên hết hạn sau 30 giây rồi ví được chia lại.
- Redis lỗi: giữ nguyên cách chia cũ, không dừng poll.
- Con trỏ từng ví nằm trong Redis, nên ví đổi chủ không mất dữ liệu. Trong vài giây lúc chia lại, một ví có thể bị hai pod cùng lấy và sinh bản ghi trùng trong Kafka. Spark streaming khử trùng ở bước `refine` trước khi ghi silver/gold.
- Đặt `SHARD_COUNT` (và `SHARD_INDEX`) thì quay về cách chia cố định như cũ.

Code: `platform/src/smplatform/ingestion/adapters/membership.py`, `platform/src/smplatform/ingestion/poller.py`. Test: `platform/tests/test_ingestion.py`.

## 8. Demo KEDA trên kind

`scripts/demo-keda.sh` dựng lại tình huống poller bị tồn đọng để thấy KEDA tăng rồi giảm pod:

```bash
./scripts/demo-keda.sh setup    # build platform (nếu thiếu), cài KEDA, áp poller + ScaledObject
./scripts/demo-keda.sh watch    # terminal 2: lag, pod hiện tại/mong muốn, pod theo node
./scripts/demo-keda.sh load     # tạo tồn đọng
./scripts/demo-keda.sh reset    # trả cấu hình poller về bình thường
```

Xem bằng biểu đồ: dashboard Grafana **KEDA autoscaling: poller** (`infra/grafana/dashboards/keda-poller.json`, `setup` và `cluster-up.sh` tự cài, hoặc `./scripts/demo-keda.sh dashboard`), mở http://localhost:30300/d/keda-poller. Gồm lag so với ngưỡng 100 block (thang log), số pod KEDA muốn và đang chạy (kèm min/max), bản ghi/giây theo từng pod (thấy pod mới nhận phần việc), số pod poller trên mỗi node.

`load` làm 2 việc:
- `PAGE_LIMIT=2`: mỗi request chỉ lấy 2 bản ghi, giả lập nguồn bị giới hạn tốc độ (Etherscan free: 3 request/giây). Dữ liệu simulator chỉ ~72k giao dịch, để nguyên 1000 bản ghi/request thì đọc lại hết trong vài chục giây, ngắn hơn chu kỳ phản ứng của KEDA (đo mỗi 30 giây, chờ ổn định 60 giây).
- Kéo lùi cursor của mọi ví trong Redis về 0 (`REWIND=all`, hoặc `REWIND=<số block>`).

Diễn biến mong đợi: lag vọt lên hàng triệu block → khoảng 1–2 phút sau KEDA nâng 2 → 4 → 6 pod → các pod mới ghi danh vào Redis và nhận phần ví của mình → lag về 0 → sau 5 phút ổn định, giảm 1 pod mỗi 2 phút về lại 2.

Lưu ý:
- Đọc lại gửi trùng ~72k bản ghi vào `transfers.v1`. Spark streaming khử trùng trước silver/gold, và bản ghi cũ đã quá watermark nên không đổi kết quả.
- Node kind gần hết RAM thì pod poller mới có thể Pending (mỗi pod xin 192Mi), cũng là một cảnh minh hoạ: trên GKE lúc đó Cluster Autoscaler sẽ thêm node.

## 9. Chưa làm

- `rpc-ingester` chưa chia được theo khoảng block, nên chỉ chạy 1 pod.
- `discord-notifier` cần ledger dùng chung (Postgres hoặc Redis) thì mới chạy được nhiều pod.
- Đổi `SHUFFLE_PARTITIONS` sau khi đã có checkpoint không có tác dụng với query có trạng thái (cửa sổ netflow), vì số partition đã ghi vào checkpoint. Muốn đổi phải xoá checkpoint.
