# Báo cáo buổi chạy GKE 15–16/12/2026

Cluster `smart-money`, GKE Standard zonal `asia-southeast1-a`, pool `data` gồm 3 × e2-standard-4 (một node mỗi zone a/b/c).
Thời gian từ 21:38 ngày 15/12 (tạo cluster) tới khoảng 01:30 ngày 16/12 (pause), giờ Việt Nam.

## 1. Dựng và deploy

| Bước | Kết quả |
|---|---|
| `gcp.sh preflight` | đăng nhập OK, billing bật, quota CPU 100/100 (cần 28) |
| `gcp.sh infra` | Terraform tạo 7 tài nguyên: cluster, pool `data`, pool `batch-spot`, budget guard, 3 job tự pause |
| `gcp.sh build` | Cloud Build SUCCESS, 24 phút, 7 image (platform, spark-jobs, spark, smbatch, simulator, hive-metastore, airflow) |
| `gcp.sh resume` | 3 VM Running ở 3 zone, autoscale 1–2 node/zone |
| `gcp.sh deploy` | 37/37 pod Running |

Kiểm luồng streaming sau deploy:

- `rpc-ingester` đọc block Ethereum thật, mỗi block khoảng 12 s, 4–37 giao dịch hợp lệ.
- Spark `smart-money-stream` có 2 executor; lô đầu: 8.712 giao dịch mới, 10 ngày tính lại, 10 cảnh báo.
- API `metrics-api`: `data_as_of` = 15:59 UTC cùng ngày (dữ liệu mới), giá ETH 1.387 USD từ CoinGecko.
- `alert-relay` kẹt "Chờ bảng gold/alerts" như lần trước; restart driver thì chạy, đẩy 41 cảnh báo vào `alerts.v1`.
- `discord-notifier` đọc đủ 41 (lag 0) nhưng bỏ cả 41 với lý do `stale` (cũ hơn `MAX_EVENT_AGE_SECONDS=900`).
  Đúng thiết kế: cảnh báo sinh từ việc tính lại lịch sử không được gửi dồn. Chưa quan sát được tin Discord mới trong buổi.

## 2. Diễn tập lỗi (`ENV_NAME=prod`)

| Drill | Kết quả | RTO | Ghi chú |
|---|---|---|---|
| 01 Kill Kafka leader khi đang ghi 30.000 bản ghi | **PASS** | 71 s | leader chuyển, ISR đủ 3, không mất bản ghi |
| 02 Mất 2/3 broker | **PASS** | 71 s | ghi `acks=all` bị từ chối (đúng CP), lên lại thì ghi được |
| 03 Mất 1/4 pod MinIO khi đang ghi | **PASS** | 61 s | đọc OK, object đã ack không sai/thiếu |
| 04 Xoá trắng drive MinIO | SKIP | – | script chặn trên prod vì phá PVC thật |
| 05 Cassandra mất 1 rồi 2/3 node | **FAIL** | 105 s | mất 1: QUORUM OK; mất 2: QUORUM bị từ chối đúng, nhưng đọc ONE cũng không ra dữ liệu (cần điều tra) |
| 06 Kill Redis master | PASS* | 121 s | **không có failover**: pod master Ready lại trước `down-after-milliseconds=60000`, nên Sentinel giữ master cũ; ghi vẫn OK |
| 07 Mất 2/4 pod MinIO (mất write quorum) | **PASS** | 229 s | đọc OK, ghi bị từ chối; stream đuổi kịp Kafka, không trùng commit |
| 08 Tắt nguyên 1 VM (mất 1 zone) | **PASS** | 334 s | Kafka, MinIO, Cassandra QUORUM, Redis đều còn phục vụ; node và mọi StatefulSet Ready lại |
| 09 Kill driver Spark (exactly-once, 20.000 bản ghi) | chưa có kết quả | – | driver mới lên sau 207 s nhưng job không xong trong 900 s |
| 10 Ghi đè + xoá nhầm bảng gold | **FAIL** | – | pha A PASS: RESTORE về 15.000 dòng trong 145 s. Pha B chạy lúc 01:03, trùng job tự pause 01:00, job verify lỗi |
| 11 Kill 1/2 Hive Metastore | không chạy | – | 01:06, node đang bị job tự pause drain, Metastore không trả lời |

Chi tiết từng drill: `Doc/drills/results.md`.

Lỗi script đã sửa trong buổi (chưa commit):

- `scripts/drills/lib.sh`: trên prod, image drill lấy từ `localhost:5001` (registry của kind) nên driver kẹt `ImagePullBackOff`.
  Nay tự lấy `<region>-docker.pkg.dev/<project_id>` từ `terraform.tfvars`.
- `05-cassandra-cap.sh`: `cqlsh` trả mã lỗi khi QUORUM bị từ chối (đúng kỳ vọng) làm `set -e` thoát script; thêm `|| true`.
- `06-redis-sentinel-failover.sh`: quá hạn chờ failover làm script thoát không ghi kết quả; nay ghi chú "không failover" và tiếp tục.

## 3. Mở rộng (KEDA, Cluster Autoscaler)

**Chưa chạy.** Lượt drill chạy lại kéo tới 01:05, trùng job tự pause lúc 01:00 (tắt autoscaling pool `data`, hạ về 0 node).
Trạng thái kiểm được sau deploy: ScaledObject `poller` READY, poller 2/6 pod, HPA `metrics-api` 3/6 pod.

## 4. Chi phí và trạng thái cuối

- Ước tính theo đơn giá (không phải số billing thật, billing trễ vài giờ): khoảng 7 giờ-máy e2-standard-4 + đĩa + Cloud Build,
  khoảng $1,5–2 (40–50 nghìn đồng), trừ vào credit.
- Pause: job tự pause 01:00 đã tắt autoscaling và hạ pool `data`; `gcp.sh pause` lúc 01:07 bị từ chối vì thao tác resize đang chạy.
  Drain chậm do PodDisruptionBudget (đã gặp lần trước). Trạng thái VM cuối cùng: xem mục 6.
- Khi pause chỉ còn đĩa PVC 219 GB (đĩa boot đã xoá cùng VM), khoảng $22/tháng, tầm 18 nghìn đồng/ngày. Hết đợt demo: `./scripts/gcp.sh destroy`.

## 5. Việc nên làm tiếp

1. Redis: hạ `sentinel.downAfterMilliseconds` (vd. 10000) để drill 06 thấy failover thật, rồi chạy lại.
2. Cassandra drill 05: xem vì sao đọc `CONSISTENCY ONE` thất bại khi còn 1/3 node (timeout hay node còn lại chưa phục vụ).
3. Chạy lại 09, 10, 11 và demo scale **trước 00:30** để không trùng job tự pause 01:00, hoặc đổi `auto_pause_hour`.
4. `alert-relay` phải restart tay sau mỗi lần deploy mới: nên cho nó tự thử lại khi bảng gold chưa có.

## 6. Trạng thái khi kết thúc (02:07 ngày 16/12)

- Thao tác resize của job tự pause chạy từ 01:05 tới khoảng 02:00 (drain chờ PDB).
- `gcp.sh pause` chạy lại lúc 02:07: thành công.
- `gcloud compute instances list`: **0 VM**. Pool `data` 0 node, autoscaling tắt; pool `batch-spot` tối đa 0 node.
- `gcp.sh cost`: không VM nào chạy, đĩa 219 GB.
- Bật lại: `./scripts/gcp.sh resume`, rồi restart driver alert-relay nếu kẹt.
