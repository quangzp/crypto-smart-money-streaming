# Báo cáo độ trễ, thông lượng và chịu lỗi (16/12/2026)

Báo cáo này trả lời 3 câu hỏi:
1. Từ lúc giao dịch lên chain đến lúc cảnh báo tới Discord mất bao lâu, chặng nào chậm nhất.
2. Vì sao chậm, và có cải thiện được không.
3. Hệ thống nhận được bao nhiêu dữ liệu và chịu lỗi tới mức nào.

Mỗi con số đều ghi rõ nguồn:
- **[đo]**: lấy từ Prometheus hoặc log thật.
- **[cấu hình]**: suy ra từ tham số trong code hoặc manifest.
- **[ước tính]**: suy luận, chưa đo.

Nguồn dữ liệu:
- Prometheus trên kind (cửa sổ 3 ngày, đến 16/12 sáng).
- Log Spark của buổi chạy GKE 15/12 và các lần chạy trước.
- Kết quả drill trong [results.md](results.md) và [gke-report-2026-12-15.md](gke-report-2026-12-15.md).

GKE không bật Cloud Logging cho container nên không truy lại được log cũ. Số đo của GKE chỉ gồm những dòng đã ghi lại trong buổi chạy.

---

## 1. Đường đi của một cảnh báo

```text
Block Ethereum
  │ ① chờ 2 confirmation + vòng poll 6 s                  rpc-ingester
  ▼
Kafka transfers.v1 (12 partition, RF=3, min.insync=2)
  │ ② chờ trigger 15 s + thời gian xử lý lô silver_gold     Spark smart-money-stream
  ▼
Delta gold/alerts (+ Cassandra)
  │ ③ chờ trigger 15 s + thời gian lô đọc CDF               Spark alert-relay
  ▼
Kafka alerts.v1
  │ ④ đọc Kafka, ghi ledger SQLite, gọi REST Discord       discord-notifier
  ▼
Discord
```

Dashboard đi một đường riêng: Spark ghi vào Cassandra, metrics-api đọc từ đó với cache 30 s, web tự poll mỗi 30 s. Giá ETH trên header lấy từ CoinGecko (cache 60 s ở client, 30 s ở API).

## 2. Độ trễ theo chặng

| Chặng | Số liệu | Nguồn |
|---|---|---|
| ① Block → Kafka | `rpc_lag_blocks` = 2 liên tục trong 24 giờ (đúng bằng số confirmation). Khoảng 2 × 12 s + tối đa 6 s chờ vòng poll, tức **24–30 s** | [đo] lag, [cấu hình] thời gian |
| ② Kafka → gold/alerts | Thời gian chờ trigger: 0–15 s [cấu hình]. Thời gian xử lý lô: xem bảng dưới | [đo] |
| ③ gold/alerts → alerts.v1 | 0–15 s chờ trigger + 1 lô Spark nhỏ | [cấu hình] |
| ④ alerts.v1 → Discord | Dưới 1 s nếu Discord không rate-limit. Có metric `notifications_delivery_latency_seconds` nhưng chưa có mẫu thật vì chưa gửi cảnh báo live nào | [ước tính] |

Thời gian xử lý một lô Spark (`stream_batch_duration_seconds`) trên kind, 3 ngày:

| Query | p50 | p95 | Ghi chú |
|---|---|---|---|
| `bronze` (ghi Delta bronze) | 19,6 s | 77,6 s | |
| `market` (giá Binance → Cassandra) | 25,4 s | 105,3 s | |
| `netflow_10m` (cửa sổ 10 phút có state) | 42,4 s | 175,7 s | |
| `silver_gold` (khử trùng, tính lại chỉ số, sinh cảnh báo) | không có mẫu | không có mẫu | Trong 3 ngày không ghi nhận lô nào hoàn tất, xem §3.1 |

Trên GKE (2 executor, log ngày 15/12 và các lần chạy trước), tốc độ xử lý mỗi lô [đo]:

| Query | Tốc độ | Ví dụ |
|---|---|---|
| `bronze` | 250–366 bản ghi/s | Lô 20.000 bản ghi xong trong khoảng 55–80 s |
| `netflow_10m` | 225–366 bản ghi/s | |
| `silver_gold` | **36–66 bản ghi/s** | Lô 46.084 bản ghi ở 66 bản ghi/s, tức khoảng 12 phút |

**Tổng độ trễ cảnh báo:**
- Trường hợp tốt (GKE, lô nhỏ): 24–30 s ở ①, cộng 15 s chờ trigger và vài chục giây xử lý ở ②, cộng 15–30 s ở ③. Tổng khoảng **1,5–2 phút** [ước tính].
- Trường hợp xấu (kind, hoặc khi đang đuổi backlog): nhiều phút đến hàng chục phút.

Mục tiêu thiết kế (kiến trúc §10.3) là p95 dưới 30 s. **Hiện tại chưa đạt.**

Đây cũng là lý do 41 cảnh báo của lô đầu trên GKE bị notifier bỏ qua vì "cũ hơn 15 phút" (`MAX_EVENT_AGE_SECONDS=900`). Lô đó là lô đuổi backlog nên mất nhiều phút; cộng thêm thời gian của chính các giao dịch, cảnh báo đã quá 15 phút khi tới notifier.

## 3. Nguyên nhân

### 3.1. Lô `silver_gold` là nút cổ chai chính

Mỗi lô ([pipeline.py](../../platform/src/smplatform/processing/streaming/pipeline.py), `start_refine`) phải làm tuần tự:

1. **Khử trùng** bằng left-anti join với **toàn bộ silver của các ngày bị chạm**. Chi phí tăng theo kích thước bảng chứ không theo kích thước lô.
2. **Tính lại toàn bộ chỉ số 1h và 1d của mọi ngày bị chạm** từ silver. Ví dụ lô 8.712 giao dịch trên GKE phải tính lại 10 ngày.
3. `MERGE` vào `gold/alerts`.
4. Ghi Cassandra 5 lần. Riêng `dump_totals` **đọc lại cả bảng gold/alerts** ở mỗi lô.
5. Gọi `localCheckpoint` 2 lần và nhiều lần `count()`/`isEmpty()`, mỗi lần là một job Spark riêng.

Hệ quả: tốc độ chỉ còn 36–66 bản ghi/s, chậm hơn `bronze` khoảng 5–7 lần, và càng chậm dần khi dữ liệu lịch sử tăng.

**Đường cảnh báo đang bị nhốt chung với đường tính chỉ số.** Một giao dịch lớn đi vào sàn chỉ cần một phép lọc stateless, nhưng phải đợi cả 5 bước trên xong mới được phát.

### 3.2. Thêm một chặng Spark chỉ để chuyển tiếp

Cảnh báo được ghi xuống Delta rồi `alert-relay` (một Spark app thứ hai) mới đọc CDF và đẩy sang Kafka. Chặng này cộng thêm 15–30 s và tốn 1 driver + 1 executor (khoảng 2,8 GiB RAM).

### 3.3. Bốn query dùng chung một Spark app, tài nguyên ít

- Trên GKE có 2 executor × 2 core = 4 core cho 4 query đồng thời.
- Trên kind chỉ còn **1 executor**: quota `requests.memory` 16Gi đã dùng 16.084Mi/16.384Mi. Spark xin executor thứ 2 (1.433Mi) và bị từ chối 276 lần trong log hiện tại (`exceeded quota`).
- Cùng lúc đó, Prometheus restart 79 lần, operator 212 lần, simulator 109 lần. App `smart-money-stream` đã được submit lại 365 lần. Máy local không đủ tài nguyên cho toàn bộ stack.

Số đo trên kind vì vậy là **cận dưới về hiệu năng**, không đại diện cho hệ thống.

### 3.4. Độ trễ cố ý ở nguồn

2 confirmation (khoảng 24 s) là để tránh reorg chain. Đây là đánh đổi đúng: cảnh báo sai do reorg tệ hơn cảnh báo chậm 24 s.

## 4. Cải thiện được không: có, theo thứ tự hiệu quả

| # | Việc | Ảnh hưởng dự kiến | Công sức |
|---|---|---|---|
| 1 | **Tách đường cảnh báo nhanh**: query riêng đọc `transfers.v1`, lọc stateless (ví quỹ → ví sàn, ≥ ngưỡng USD, broadcast join bảng nhãn + baseline), khử trùng bằng `dropDuplicatesWithinWatermark`, ghi thẳng `alerts.v1`. `silver_gold` chỉ còn lo chỉ số và đối soát `provisional → final` | ② + ③ từ phút xuống **5–10 s**. Bỏ được app `alert-relay` | 1–2 ngày (đã có `gold.alert_rows`, logic lọc dùng lại được) |
| 2 | Trigger của query cảnh báo 15 s → 2–5 s | −10 s | Đổi biến `TRIGGER` |
| 3 | Bỏ việc đọc lại toàn bảng ở `silver_gold`: `dump_totals` cộng dồn theo lô; chỉ tính lại giờ bị chạm thay vì cả ngày | `silver_gold` nhanh gấp nhiều lần, không chậm dần theo lịch sử | 1 ngày |
| 4 | Đưa 4 query vào FAIR scheduler pool, hoặc tách thành 2 app (nhanh và chỉ số) | Lô chỉ số không chặn lô cảnh báo | Vài giờ |
| 5 | Tăng `maxExecutors` 3 → 6 (trần hữu ích = 12 partition / 2 core) | Đuổi backlog nhanh gấp khoảng 2 lần | Đổi manifest, tốn thêm node |
| 6 | Nguồn: đăng ký `newHeads` qua WebSocket thay vì poll 6 s; tuỳ chọn 1 confirmation cho cảnh báo "provisional" | −6 đến −12 s | Vài giờ |
| 7 | Kind: tăng quota hoặc tắt bớt thành phần không cần khi demo (ví dụ Hive Metastore đang chạy 2 bản, 320Mi mỗi bản) | Kind đủ chạy 2–3 executor | Đổi quota |

Làm #1, #2, #6: tổng độ trễ dự kiến khoảng **24 s (confirmation) + 5–10 s ≈ 30–35 s** [ước tính], gần mục tiêu thiết kế. Muốn dưới 30 s nữa thì phải hạ còn 1 confirmation cho bản provisional.

**Cách đo lần tới.** Mỗi chặng đã có mốc thời gian: `block_time`, Kafka `CreateTime`, `ingest_ts`, `detected_at`, và histogram `notifications_delivery_latency_seconds`. Chỉ cần chạy GKE 30 phút với ngưỡng cảnh báo hạ xuống khoảng 100k USD để có đủ mẫu p50/p95 theo chặng.

## 5. Khả năng nhận nhiều dữ liệu

**Đã kiểm chứng [đo]:**
- Kafka `transfers.v1` có 12 partition, RF=3. Đây là trần song song của Spark streaming.
- `bronze` trên GKE xử lý 250–366 bản ghi/s với 2 executor. Tức khoảng 20–30 triệu bản ghi/ngày cho tầng nhận và lưu thô.
- Lô replay lịch sử trên kind (10/2026): 876.801 giao dịch trong một lô, tính lại 91 ngày, ra 183 cảnh báo.
- Backpressure: `maxOffsetsPerTrigger=20000` chặn lô quá lớn. Phần dư nằm lại trong Kafka dưới dạng lag, không làm sập job.
- Phía thu thập scale ngang: KEDA tăng `poller` 2 → 6 pod theo lag block; các pod tự chia ví qua Redis. Đã chạy trên kind ([SCALING.md](../SCALING.md) §7). **Chưa demo trên GKE** vì trùng giờ tự pause.

**Tải thực tế hiện nay [đo]:**
- `rpc-ingester` chỉ theo dõi ví đã gắn nhãn, ra khoảng 0,5 bản ghi/s.
- `transfers.v1` tăng khoảng 0,53 offset/s.
- Tầng nhận còn dư khoảng 500 lần; tầng `silver_gold` còn dư khoảng 70–130 lần.

**Giới hạn hiện tại:**
- `silver_gold` (36–66 bản ghi/s) là trần thật của toàn pipeline. Bật `RPC_WATCH_ALL=1` (lấy mọi transfer USDT/USDC/WBTC/ETH) sẽ tăng tải lên nhiều bậc, và khi đó `silver_gold` sẽ tụt lại nếu chưa làm #1 và #3 ở §4.
- Trần song song là 12 partition. Muốn hơn phải tăng partition **trước** khi có checkpoint thật, vì đổi sau sẽ phá thứ tự theo `from_address`.

## 6. Chịu lỗi

**Thiết kế:**

| Tầng | Cơ chế |
|---|---|
| Kafka | RF=3, `min.insync.replicas=2`: mất 1 broker vẫn ghi, mất 2 thì từ chối ghi thay vì mất dữ liệu |
| Spark | Checkpoint offset; ghi Delta idempotent theo `batch_id`; khử trùng trước silver. Driver chết thì Spark Operator chạy lại từ checkpoint |
| Notifier | Ghi ledger SQLite trước khi commit offset; mỗi cảnh báo có `alert_id` cố định nên không gửi trùng; lỗi vĩnh viễn đẩy sang DLQ |
| MinIO | Erasure coding 4 node: mất 1 node vẫn đọc/ghi; mất 2 node thì vẫn đọc được, không ghi được |
| Cassandra | RF=3, đọc/ghi `LOCAL_QUORUM` |
| Redis | Sentinel 3 bản, quorum 2 |
| Hạ tầng GKE | Pool `data` rải trên 3 zone; PodDisruptionBudget; Cluster Autoscaler |
| Lakehouse | Delta time travel / RESTORE; batch layer đọc lại bronze bất biến để đè số chính thức |

**Kết quả drill trên GKE (15/12) [đo]:**

| Drill | Lỗi tiêm vào | Kết quả | Thời gian phục hồi |
|---|---|---|---|
| 01 | Kill Kafka leader | PASS | 71 s |
| 02 | Mất 2/3 broker | PASS (từ chối ghi đúng thiết kế, không mất dữ liệu) | 71 s |
| 03 | Mất 1 pod MinIO | PASS | 61 s |
| 05 | Mất 2/3 node Cassandra | **FAIL**: QUORUM bị từ chối đúng, nhưng đọc mức ONE cũng trả 0 | 105 s |
| 06 | Kill Redis master | PASS*: ghi vẫn chạy, nhưng pod về trước ngưỡng 60 s nên Sentinel không failover | 121 s |
| 07 | MinIO mất write quorum | PASS | 229 s |
| 08 | Mất cả 1 VM (1 zone) | PASS | 334 s |
| 09 | Spark exactly-once khi kill driver | Chưa có kết quả (job không xong trong 15 phút) | – |
| 10 | Khôi phục lakehouse | Phần A (RESTORE) PASS 145 s; phần B trùng giờ tự pause | – |
| 11 | Hive Metastore | Chưa chạy | – |

Đã chứng minh: mất broker, mất node lưu trữ, mất cả một zone, hệ thống đều tự phục hồi trong khoảng 1–6 phút mà không mất dữ liệu.

Còn thiếu:
- Drill 09 (exactly-once) là bằng chứng quan trọng nhất cho chịu lỗi ở tầng xử lý nhưng chưa có kết quả. Rất có thể liên quan §3.1: sau khi driver restart, lô `silver_gold` đầu tiên phải xử lý lại toàn bộ lô dở dang (`resumed=True` dùng `cleaned` thay vì `new`), nên chạy quá 15 phút.
- Drill 05 cần điều tra vì sao đọc mức ONE thất bại.
- Redis nên hạ `down-after-milliseconds` 60000 → 10000 để failover thật sự xảy ra.

## 7. Kết luận

- **Chịu lỗi: đạt yêu cầu chính.** Hạ tầng lưu trữ và hàng đợi qua được các lỗi node, broker và zone. Cần chạy lại 09, 10, 11 và sửa 05 để đủ bộ.
- **Nhận dữ liệu: tầng nhận dư nhiều.** Kafka 12 partition và Spark bronze khoảng 300 bản ghi/s, cùng với KEDA scale phía thu thập. Trần thật là `silver_gold`.
- **Độ trễ: chưa đạt SLO 30 s.** Nguyên nhân chính là đường cảnh báo bị gộp chung với lô tính chỉ số nặng và đi qua thêm một chặng relay. Tách đường cảnh báo nhanh (§4 #1) là việc có lợi nhất, dự kiến đưa độ trễ về khoảng 30–35 s, phần lớn là 2 confirmation cố ý.

---

## 8. Đo thật sau khi làm đường cảnh báo nhanh (GKE, 16/12 chiều)

**Đã làm (§4 việc #1 và #2):**
- Thêm query `fast_alerts` ([fast_alerts.py](../../platform/src/smplatform/processing/streaming/fast_alerts.py)). Query đọc thẳng `transfers.v1` từ offset mới nhất, khử trùng trong watermark 30 phút, broadcast join nhãn, lọc rồi ghi thẳng `alerts.v1`. Trigger 2 s.
- Không còn chờ `silver_gold` và `alert-relay`. Relay vẫn chạy song song cho bản trong gold. `alert_id` giống nhau nên notifier không gửi trùng.
- Chỉ bản ghi có `source=rpc` (đọc từ chain) được gắn `live`. Dữ liệu từ simulator không lên được kênh live.
- Image `spark-jobs:0.3.0-6`.

**Cấu hình buổi demo:**

| Tham số | Giá trị demo | Mặc định |
|---|---|---|
| `FAST_ALERT_THRESHOLD_USD` | 10.000 | 1 triệu, lấy từ `config/gold.yaml` |
| `DISCORD_MIN_USD` | 10.000 | 1 triệu |
| `FAST_ALERT_RULE` | `any_to_exchange`: mọi ví không phải sàn chuyển vào sàn | `fund_to_exchange` |

Đổi luật vì dữ liệu Cassandra cho thấy từ 14/12 đến nay chỉ có 4 giao dịch FUND_MM → sàn ≥ 10k. Trong khi đó ví chưa gắn nhãn → sàn ≥ 10k có 546 giao dịch, khoảng 10 giao dịch/giờ. Tin theo luật demo ghi rõ "luật demo: mọi ví → sàn" ở footer Discord.

**Kết quả [đo]:**
- Discord nhận cảnh báo live đầu tiên lúc 08:06:28 UTC. Trong 30 phút đầu có 20 tin gửi thành công (HTTP 200).
- Đã đối chiếu 2 giao dịch trên Ethereum mainnet qua RPC công khai, cả hai khớp block, ví gửi và số ETH:
  - `0xd2057a…`: block 26.641.592, 1.076 ETH → Coinbase.
  - `0x84201a…`: block 26.641.600, 454 ETH → Crypto.com.
- Độ trễ từ block đến lúc publish `alerts.v1`, khi hệ thống chạy ổn định: **52–66 s**. Lô ngay sau restart lên tới 265–349 s.
- Độ trễ từ block đến khi tin hiện trên Discord (giờ gửi trừ giờ block, 5 tin đầu): **77–104 s**.
- Notifier, từ phát hiện đến gửi Discord: trung bình **10,6 s** (`notifications_delivery_latency_seconds` 211 s / 20 tin). Phần lớn là do giới hạn 10 tin/phút khi nhiều cảnh báo đến cùng lúc.

So với trước khi sửa: đường cũ mất hàng phút đến hàng chục phút, và cảnh báo thường quá 15 phút nên bị bỏ. Nay khoảng 1–1,5 phút từ block đến Discord.

**Vì sao vẫn chưa đạt 30 s:**

| Phần | Thời gian | Ghi chú |
|---|---|---|
| Confirmation | khoảng 24–30 s | Cố ý, để tránh reorg |
| Lô `fast_alerts` | 20–40 s một lô | Dù trigger là 2 s. Query đang chia 3 executor với 4 query khác; chưa bật FAIR pool và chưa tách app (§4 #4) |
| Notifier | khoảng 10 s | Do giới hạn tin/phút |

**Lỗi gặp khi chạy [đo]:**
- Thêm query thứ 5 khiến executor 1g bị OOMKilled (3 executor, khoảng 08:12–08:15 UTC). Spark Operator tự chạy lại driver; checkpoint giữ offset nên không mất cảnh báo. Đây cũng là một ca chịu lỗi thật.
- Đã nâng `executor.memory` 1g → 2g trên GKE. Sau đó chạy ổn định, không còn OOM.
- Manifest gốc [stream.yaml](../../infra/k8s/base/app/stream.yaml) **chưa đổi**, vì kind đang kín quota RAM (§3.3). Cần quyết định trước khi deploy lại.
