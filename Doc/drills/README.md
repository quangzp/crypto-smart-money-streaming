# Diễn tập lỗi (Fault-injection drills)

Mỗi drill: **precheck** (hệ thống khỏe) → **inject** đúng 1 lỗi, mốc T0 → **observe** thời gian tự phục hồi (RTO) →
**verify** bất biến dữ liệu → **recover**. Kết quả tự nối vào [`results.md`](results.md) — bằng chứng cho Lessons Learned
"Chịu lỗi", "Xử lý luồng", "Giám sát & gỡ lỗi" (kèm ảnh Grafana cùng khung giờ).

Drill **dữ liệu** (DD1–DD12: dữ liệu có còn đúng sau sự cố — bất biến I1–I6, proxy lỗi trước Data API,
bộ drill offline `python -m smbatch.drills run`, drill Real-time trên Docker `python -m smplatform.drills run`, chu kỳ batch `python -m smbatch.drills_docker run`):
xem [data-drills.md](data-drills.md).

```bash
./scripts/drills/run-all.sh             # staging (kind)
ENV_NAME=prod ./scripts/drills/run-all.sh   # GKE
./scripts/drills/run-all.sh 03 09       # chỉ chạy drill chọn
```

| # | Lỗi tiêm vào | Cơ chế được kiểm | Kỳ vọng (PASS khi) |
|---|---|---|---|
| 01 | Giết broker **leader** khi producer ghi 30k bản ghi (acks=all, idempotent) | Bầu leader mới, ISR, producer retry | Offset tăng ≥ 30k (không mất bản ghi đã ack); ISR đủ 3 lại |
| 02 | Giết **2/3 broker** cùng lúc | `min.insync.replicas=2` — chọn **CP** | Ghi bị **từ chối** khi còn 1 broker; ghi lại được khi broker trở lại |
| 03 | Giết **1/4 pod MinIO** khi client ghi object mỗi giây | Erasure coding EC:2, write quorum 3/4, heal khi pod về | Đọc/ghi tiếp tục; mọi object đã ack đọc lại đúng; RTO = 4/4 Ready + 4 drive online |
| 04 | **Thay drive trống** cho 1 pod MinIO (xóa PVC + pod, chỉ staging) | Dựng lại từ 3 drive còn lại, `mc admin heal -r` | Đọc đúng checksum khi drive trống; drive mới có đủ shard; không object nào trong `lake/` biến mất |
| 05 | Mất **1 rồi 2** node Cassandra | Tunable consistency (RF=3) — **CAP** | Mất 1: QUORUM OK · mất 2: QUORUM bị từ chối, ONE vẫn đọc được |
| 06 | Giết **Redis master** | Sentinel quorum 2, failover | Có master mới, SET thành công |
| 07 | Mất **2/4 pod MinIO** trong 120 s (mất write quorum) | Read quorum 2 / write quorum 3 — chọn **CP**; checkpoint stream trên MinIO | Đọc OK, ghi bị **từ chối**; khi pod về stream `smart-money-stream` chạy tiếp: mỗi batchId đúng 1 commit Delta, số dòng bronze = số bản ghi Kafka theo offset checkpoint |
| 08 | Mất **nguyên 1 node** (= 1 zone) | Anti-affinity mọi tầng, PDB | Trong lúc mất: Kafka ghi, MinIO đọc + ghi (3/4 drive), Cassandra QUORUM, Redis đều OK (4/4) |
| 09 | Giết **driver Spark Structured Streaming** giữa chừng (Kafka → Delta trên MinIO) | Checkpoint offset + Delta sink idempotent + operator restart | Kết quả cuối `total = distinct = N` → không mất, không trùng |
| 10 | Job lỗi **ghi đè** bảng gold, rồi **xóa nhầm** cả thư mục bảng (`mc rm`) | Delta time travel (`RESTORE … VERSION AS OF`) + MinIO object versioning (`mc undo`) — EC không cứu được lỗi người | Số dòng + sum(id) sau mỗi lần khôi phục = trước sự cố |
| 11 | Giết 1/2 **Hive Metastore** | Stateless sau Service | Thrift :9083 trả lời (≤ 1 lần lỗi / 15 lần thăm dò) |

## Ghi chú khi viết báo cáo

- **Trạng thái 2026-11-22 — chưa chạy lại 01, 07, 09, 10 kèm verify dữ liệu.** Cụm kind HA (1+3 node)
  cần ~16–18 GB RAM trong Docker; máy dev hiện có 23,7 GB, WSL giới hạn 10 GB — không đủ, và lần chạy
  tải nặng cùng ngày đã làm WSL treo. Chịu lỗi **dữ liệu** đã có bằng chứng đầy đủ qua DD1–DD12
  ([data-drills.md](data-drills.md)); 4 drill này bổ sung bằng chứng **HA hạ tầng** (replication Kafka,
  quorum MinIO, Spark Operator tự khởi động lại, versioning MinIO). Chạy sau trên GKE
  (`ENV_NAME=prod ./scripts/drills/run-all.sh 01 07 09 10`) hoặc trên kind khi máy đủ RAM.

- **"Exactly-once" (drill 09)** nói đúng là *effectively-once*: Kafka source replay được + checkpoint offset + sink idempotent.
  Kết quả đúng ngay cả khi một micro-batch được chạy lại.
- **Drill 02, 07 và 05** minh họa CAP: Kafka và MinIO chọn nhất quán (từ chối ghi khi thiếu quorum), Cassandra cho phép
  chọn theo từng truy vấn.
- **Drill 04** phá dữ liệu 1 drive thật → mặc định ghi `SKIP` trên prod (`ALLOW_PROD=1` để ép). **Drill 07** tạm scale
  StatefulSet `minio` về 2 (trap luôn trả về 4) để giữ 2 pod chết đủ lâu quan sát stream.
- **Drill 08** chọn node chứa đúng 1 pod MinIO (4 pod / 3 node rải 2-1-1); mất node chứa 2 pod chính là kịch bản drill 07.
- **Drill 08 trên staging** chỉ là "zone giả lập" (cùng máy vật lý). Trên prod là dừng VM thật; GKE auto-repair có thể tạo lại VM.
- Drill chưa có: mất mạng giữa các node (NetworkPolicy), Spot bị thu hồi (quan sát tự nhiên trên pool `batch-spot`),
  `mc mirror` lakehouse sang GCS khác region + restore toàn cụm (T4.1).
