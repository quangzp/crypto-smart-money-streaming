# Fault Tolerance — tình huống lỗi, cơ chế chịu lỗi, lỗ hổng

> Tạo 2026-10-15. Rà soát thiết kế (`architecture.md` §3/§10, `boundary-contract.md` v3.1,
> `ingestion.md`, `streaming.md`, `gold.md`, `tasks/plan.md`) đối chiếu với code hiện có
> (`platform/src/smplatform/`, `docker-compose.dev.yml`). Phục vụ rubric #11 (Fault Tolerance),
> #5 (retry/circuit breaker), #8 (scaling dưới tải).
>
> **Trạng thái:** mọi số RPO/RTO ở §6 là **mục tiêu đề xuất, chưa đo**. Các lỗ hổng ở §5 chưa sửa.
> Lưu ý: poller REST v1 đã được thay bằng **batch ingest** (T3.0b, 2026-10-15: `complete` dải SAU khi ghi
> bronze, lease hết hạn ⇒ làm lại, đã kill -9 thử) và sẽ có **listener** (T3.0d) — lỗ hổng của poller vẫn ghi
> lại vì **không được lặp lại** khi viết listener.

## 1. Nguyên tắc chịu lỗi của hệ thống

1. **Hai luồng thu thập độc lập (AD9 + `architecture.md` §10.5).** Luồng Real-time (WS → Kafka → stream,
   `provisional`) và luồng Batching (`/v3/transfers` đã chốt → raw + bronze → silver → gold, `final`)
   chỉ gặp nhau ở Postgres và bảng tham chiếu. Luồng Real-time hỏng → `final` bắt lại alert bị bỏ lỡ;
   batch hỏng → stream chạy tiếp với nhãn/baseline gần nhất.
2. **At-least-once + sink idempotent = effectively-once.** Watermark/con trỏ/checkpoint chỉ tiến
   **sau khi** ghi xong; mọi sink ghi theo khóa tự nhiên (silver MERGE `dedup_key`, gold MERGE upsert,
   Postgres upsert `alert_id`, cấm hạ cấp `final → provisional`).
3. **Replay được.** Raw zone giữ response gốc; bronze append-only; Delta time travel; silver dựng lại
   từ bronze (xóa checkpoint, chạy lại).
4. **Cô lập nguồn ngoài.** tenacity retry + circuit breaker quanh Data API; giá Binance có cache,
   mirror khi 451, không retry 418; lỗi một lượt không làm chết tiến trình.
5. **Quá tải: luồng Real-time được phép bỏ tải (shed), luồng Batching chỉ được chậm lại, không được bỏ.**
   *(chốt mới tại tài liệu này)* — vì `final` bù cho phần `provisional` bị bỏ, nhưng không gì bù cho
   phần `final` bị bỏ.

## 2. Ma trận lỗi dữ liệu và nguồn ngoài

| Tình huống | Cơ chế hiện có | Đánh giá | Lỗ hổng (§5) |
|---|---|---|---|
| Mock Data API chết / chậm | retry + circuit breaker; `run_forever` sống tiếp | ✅ | G9 |
| WS rớt / bị đóng `4429` / `4503` | resume `from_block = complete_through_block + 1` | ⚠️ | G5 |
| Nguồn rewind (loop/seek lùi) | `reset_watermark` + dedup phía sau | ✅ | — |
| Nguồn đổi schema (thêm field) | silver luật `unexpected_field` → quarantine (không mất) | ⚠️ vẫn cần cảnh báo tỉ lệ quarantine | G4 |
| Binance down / thiếu giá | cache, forward-fill; không có giá → silver quarantine `missing_price` (không còn `value_usd = 0`) | ✅ bắt lại được: sửa bảng giá + dựng lại silver | G3 (đã giải) |
| Kafka không nhận được message khi produce | — | ❌ mất dữ liệu ở Kafka | G1 |
| Stream dừng lâu hơn Kafka retention | `failOnDataLoss=true` | ⚠️ query chết, chưa có quyết định | G15 |
| Reset checkpoint / alert job khởi động lần đầu | `startingOffsets=earliest` | ❌ phát lại cả retention → spam Telegram | G7 |
| Nhiều batch ingest worker song song | worker chỉ ghi raw (đường dẫn riêng theo dải); loader raw → bronze là writer Delta duy nhất | ✅ không còn commit Delta đè nhau | G2 (đã giải) |
| Sửa luật / giá | dựng lại bronze (từ raw) / silver (từ bronze + `prices_daily`) | ✅ identical, đã kiểm | G3 (đã giải) |
| Đọc bảng nhãn / baseline lỗi | giữ bản broadcast cũ | ⚠️ không biết bảng đã cũ bao lâu | G12 |
| Reorg (production) | `head − N` (N=2), trạng thái `retracted` | ⚠️ mock không mô phỏng reorg — chưa từng test | — |
| Bản ghi lẻ hỏng | silver → quarantine kèm lý do (gốc còn ở bronze + raw) | ✅ | G4 (ngưỡng) |

## 3. Ma trận service bị kill (crash, SIGKILL, OOM, evict)

Hai câu hỏi cho mỗi service: **(1) khởi động lại có mất/trùng không**, **(2) ai khởi động lại, phát
hiện bằng cách nào**.

| Service | Điều xảy ra | Cơ chế hiện có | Thiếu |
|---|---|---|---|
| Simulator | Batch ingest: breaker mở, con trỏ không tiến. Listener: WS đóng | breaker + retry | Vòng reconnect WS có backoff + jitter; simulator restart có thể làm head lùi (nhánh rewind) — chưa test |
| Listener | Buffer producer chưa flush bị mất; luồng Real-time "mù" trong lúc chết | `final` bù | Con trỏ resume bền (G5); bắt SIGTERM để flush (G10); liveness phát hiện **treo** — contract gửi `head` ≥ 1 lần/5s, im > ~15s ⇒ reconnect |
| Batch ingest worker | Chết giữa một dải: raw đã ghi, bronze có thể chưa | commit Delta atomic; con trỏ chưa tiến ⇒ làm lại dải, bronze trùng, silver dedup | Fencing cho worker zombie khi lease hết hạn (G13) |
| Kafka broker | Producer đệm (`buffer_memory`) rồi block (`max_block_ms`) rồi `send` lỗi; Spark task retry hết `spark.task.maxFailures` ⇒ **query chết** | — | Compose: Kafka **không có volume** ⇒ `down` mất topic, checkpoint Spark giữ offset cũ ⇒ lỗi `failOnDataLoss` (G11); 1 broker RF=1 ⇒ broker chết là luồng Real-time dừng |
| Spark stream — driver | Mất query; khởi động lại từ checkpoint, state netflow nạp lại | checkpoint + MERGE; test kill -9 (local FS) | Đo thời gian phục hồi theo kích thước state; kill giữa foreachBatch ⇒ `alerts.v1` produce trùng (G7); checkpoint trên S3A chưa test (G8) |
| Spark stream — executor | Task retry; state store nạp lại trên executor khác | decommission (K8s, AD7) | Local `local[*]` không tách được driver/executor |
| Gold batch | Ghi 3 bảng **lần lượt** — chết giữa chừng ⇒ `alerts` mới, `netflow` cũ; đẩy Postgres dở dang | MERGE idempotent, chạy lại là đúng | Orchestrator retry (CronJob `backoffLimit`); `source_silver_version` để phát hiện các bảng lệch nhau |
| Dispatcher | Kill sau khi gửi Telegram, trước khi commit ⇒ gửi trùng; ghi "đã gửi" trước khi gửi ⇒ có thể mất | "idempotent theo `alert_id`" (T4.5) | Chọn và ghi rõ: **chấp nhận trùng hiếm** + bảng `notifications_sent(alert_id, signal_state)` (G7) |
| Postgres | foreachBatch ném lỗi ⇒ **query Spark chết**; batch đẩy dở | checkpoint ⇒ replay khi chạy lại | Retry có giới hạn trong foreachBatch trước khi để query chết; ai khởi động lại query (G10) |
| MinIO | Bronze ghi lỗi ⇒ làm lại; reload bảng tham chiếu lỗi ⇒ giữ bản cũ; **checkpoint alert job trên MinIO ⇒ query luồng Real-time chết** | — | MinIO đang **nằm trên luồng Real-time** qua checkpoint — mâu thuẫn AD9. Cân nhắc checkpoint luồng Real-time trên PVC / đĩa local (G14) |

**Lỗ hổng chung — ai khởi động lại?**

- Local: app chạy trên host, không supervisor; compose không đặt `restart:` cho Kafka/MinIO/Postgres.
- K8s: Deployment tự restart; `SparkApplication` cần `restartPolicy: OnFailure`; CronJob cần `backoffLimit`.
- Graceful shutdown: không app nào bắt SIGTERM (`run_forever` của poller cũng không). K8s cho 30s ân
  hạn ⇒ listener/dispatcher phải flush/commit trong khoảng đó.

## 4. Ma trận quá tải

Nguồn tải: replay 100x / loop, burst (flash dump 10x), block lớn (tới 1.461 bản ghi), và **dồn backlog
sau khi một service chết rồi sống lại** (hay bị quên nhất).

| Chặng | Khi quá tải | Có sẵn | Thiếu |
|---|---|---|---|
| WS → listener | Hàng đợi server 1.000 message đầy ⇒ đóng `4429` ⇒ resume | contract §2.7 | Listener **luôn** chậm hơn nguồn ⇒ lặp vòng đóng → resume → tụt. Cần chính sách: tụt > X block ⇒ nhảy về head, đếm metric block bị bỏ (shed — nguyên tắc 5) |
| Listener → Kafka | Buffer producer đầy ⇒ `send` block ⇒ dẫn tới `4429` | chuỗi backpressure tự nhiên | Produce theo lô (`linger_ms`, `batch_size`), không flush từng message |
| Kafka | Load test loop dài làm đầy đĩa Docker | — | `retention.ms` / `retention.bytes` cho `transfers.v1`, `alerts.v1` (G11) |
| Spark stream | Tốc độ xử lý < tốc độ vào ⇒ lag tăng mãi ⇒ alert ra muộn | `maxOffsetsPerTrigger` | **Mặc định không giới hạn** (`batch/silver/job.py`) ⇒ restart sau thời gian chết, batch đầu đọc cả backlog ⇒ OOM; state netflow nên dùng RocksDB state store; chính sách cho alert ra muộn (gắn cờ / dispatcher bỏ qua alert quá cũ) (G16) |
| Stream → Postgres | Upsert từng row chậm ⇒ foreachBatch dài ⇒ lag tăng | — | COPY vào bảng tạm + `INSERT … ON CONFLICT`; giới hạn connection; Streamlit đọc chung DB ⇒ index |
| Batch ingest | Backlog lớn sau thời gian chết | chia dải + lease + HPA (Phase 4) | Giới hạn kích thước dải; G2; file nhỏ (G17) |
| Gold batch | Đọc **toàn bộ silver** mỗi lần ⇒ thời gian chạy tăng tuyến tính theo lịch sử | — | Chỉ tính lại partition `date` bị ảnh hưởng, hoặc Delta Change Data Feed |
| Dispatcher → Telegram | Burst ở 100x vượt giới hạn Telegram (~30 msg/s; nhóm ~20 msg/phút) ⇒ 429 | — | Rate limiter; ưu tiên CRITICAL; gộp HIGH thành digest; tôn trọng `retry_after` |
| Bộ nhớ node (kind single-node) | OOMKilled ⇒ quay về §3 | `infra-ram.md` (commit `9dffb0f`) | Requests/limits cho mọi pod; load test **khi đã có limits** |

## 5. Lỗ hổng và hướng sửa

### P0 — mất dữ liệu hoặc sai kết quả

- **G1. Watermark tiến trước khi Kafka xác nhận.** `ingest/poller.py` gọi `set_watermark` mỗi trang
  nhưng `flush()` chỉ ở cuối lượt; `KafkaSink.send` bỏ future ⇒ lỗi gửi bị nuốt ⇒ thực tế
  **at-most-once**. Tài liệu ghi "idempotent producer" nhưng code không đặt `enable_idempotence`.
  *Sửa (áp cho listener T3.0d):* `flush()` + kiểm tra kết quả gửi rồi mới tiến con trỏ; bật
  idempotence; cấu hình `retries` / `delivery_timeout_ms`.
- **G2. Ghi Delta đồng thời trên MinIO — đã giải (2026-10-16).** `AWS_S3_ALLOW_UNSAFE_RENAME=true` (`ingest/bronze.py`) chỉ
  an toàn với **một** writer. Batch ingest nay chỉ ghi raw (file riêng theo dải) và loader raw → bronze là
  writer Delta duy nhất; phần dưới giữ làm lịch sử vấn đề.
  *Sửa:* conditional put (`AWS_CONDITIONAL_PUT=etag`, MinIO hỗ trợ), hoặc worker ghi raw/staging +
  một tiến trình duy nhất commit bronze.
- **G3. Không sửa lại được `value_usd` — đã giải (2026-10-16, T3.0g).** Giá không còn gắn cứng ở ingest: silver
  join bảng `prices_daily`, thiếu giá ⇒ quarantine `missing_price`, sửa giá = chạy lại job giá + dựng lại silver.
  Phần mô tả dưới giữ làm lịch sử. Vấn đề ban đầu: thiếu giá ⇒ `value_usd = 0` (`ingest/prices.py`) ⇒ alert
  biến mất im lặng; giá chỉ lấy **lúc khởi động** (`poller_cli.py`); silver MERGE insert-only
  (`batch/silver/sink.py`) nên chạy lại gate/giá không cập nhật row cũ.
  *Sửa:* tính `value_usd` ở silver/gold từ bảng giá riêng (không gắn cứng vào bronze); metric
  `price_missing_total`; lấy lại giá định kỳ.
- **G4. Bỏ DLQ nhưng không có ngưỡng dừng.** Tỉ lệ loại > X% trong cửa sổ (dấu hiệu nguồn đổi schema)
  ⇒ batch ingest **dừng, không tiến con trỏ**; listener phát cảnh báo vận hành (luồng Real-time không có
  raw ⇒ bỏ là mất vĩnh viễn). Metric `rejected_ratio` + ngưỡng cảnh báo.
  *Đã làm ở silver (T3.4, 2026-10-17):* cảnh báo (không dừng) khi tỉ lệ quarantine tổng/theo lý do vượt ngưỡng
  (`rules/quarantine_monitor.py`, `config/gold.yaml` mục `quality`); dừng ingest + listener vẫn thuộc T3.0d.

### P1 — dừng hệ thống, gửi trùng, không khôi phục được

- **G5. Listener không có trạng thái resume.** Lưu `complete_through_block` (đã Kafka ack) vào
  Postgres; phát hiện khoảng hở (`from_block ≠ last + 1`) bằng metric; tụt quá X block ⇒ nhảy về head.
- **G7. Alert trùng / spam.** foreachBatch replay ⇒ `alerts.v1` produce lại; dispatcher cần
  `notifications_sent` + xử lý Telegram 429; alert job lần đầu đọc `latest`; dispatcher chặn alert có
  event-time quá cũ so với head.
- **G8. Checkpoint Spark trên S3A.** Rename trên S3A không atomic ⇒ crash giữa commit có thể hỏng
  metadata checkpoint. Test kill -9 hiện chỉ trên local FS ⇒ chạy lại drill trên `s3a://`.
- **G10. Không ai khởi động lại; không graceful shutdown.** Xem §3 "Lỗ hổng chung".
- **G11. Compose Kafka thiếu volume, thiếu retention, thiếu `restart:`.**
- **G14. MinIO trên luồng Real-time qua checkpoint alert job.**
- **G15. `failOnDataLoss` chưa quyết định.** Đề xuất: alert/netflow job (luồng Real-time) đặt `false` +
  metric (batch bù); job nào còn đọc Kafka mà cần đủ dữ liệu thì giữ `true`.
- **G16. `maxOffsetsPerTrigger` mặc định không giới hạn; state netflow chưa dùng RocksDB.**

### P2 — vận hành

- **G9. Circuit breaker** (`ingest/api.py`): lỗi 4xx (422) vẫn retry 6 lần và tính vào breaker;
  half-open cho mọi request đi qua thay vì 1 request thử. Sửa trước khi lấy bằng chứng rubric #5.
- **G12. Độ cũ bảng tham chiếu:** gauge `label_registry_age_seconds`, `baseline_age_seconds` + ngưỡng;
  `unpersist` broadcast cũ khi nạp lại.
- **G13. Fencing lease** (`lease_epoch`) khi commit con trỏ batch ingest; con trỏ cập nhật kiểu MAX.
- **G17. File nhỏ ở bronze:** mỗi trang là một commit Delta ⇒ job OPTIMIZE/VACUUM; retention VACUUM
  phải khớp lời hứa time travel.
- **G18. Raw zone:** `seq = len(glob)` (`ingest/rawzone.py`) tranh chấp khi nhiều worker; khi chuyển
  MinIO đặt tên cố định `{from_block}-{to_block}.json.gz` để ghi đè idempotent.
- **G19. Không có cảnh báo vận hành tới T4.8 (tuần 8).** Tối thiểu: gauge `last_success_ts` cho mọi
  thành phần + script kiểm tra độ tươi.

## 6. RPO / RTO theo thành phần (mục tiêu đề xuất — chưa đo)

| Thành phần | RPO | RTO mục tiêu | Ghi chú |
|---|---|---|---|
| Simulator (Bài 1) | — (SQLite là nguồn) | khởi động tay | Bài 2 không phụ thuộc control plane |
| Listener | luồng Real-time: block trong lúc chết có thể mất ở `provisional`; `final` = 0 | < 30s | Cần G1 + G5 |
| Batch ingest | 0 (con trỏ + raw zone) | < 2 phút | Cần G2 khi nhiều worker |
| Kafka | trong retention: 0; mất volume: toàn bộ topic (luồng Real-time) | < 2 phút | RF=1 — HA chỉ ở mức config (Not Doing) |
| Spark stream (alert/netflow) | 0 (checkpoint) | < 2 phút (SLO §9.3) | Đo theo kích thước state |
| Job làm sạch silver | 0 (dựng lại từ bronze) | lượt kế | — |
| Gold batch | 0 (tính lại từ silver) | lượt kế | Cần orchestrator retry |
| MinIO | hiện tại: **không có backup** ⇒ mất toàn bộ lakehouse + checkpoint | khôi phục tay | Đề xuất `mc mirror` định kỳ (T4.1) |
| Postgres | `final`: tính lại từ gold; `provisional`: không tái lập chính xác | khôi phục tay | Đề xuất `pg_dump` định kỳ (T4.1) |
| Dispatcher | 0 (offset + `notifications_sent`); có thể gửi trùng hiếm | < 30s | Cần G7 |

## 7. Drill cần có (bằng chứng rubric #11, #8)

Kết hợp §3 × §4: **kill service giữa burst** rồi đo, không chỉ kill lúc nhàn rỗi.

| Drill | Đo | Task |
|---|---|---|
| Kill listener giữa burst 100x | block hụt ở `provisional`; recall luồng Real-time; thời gian resume | T3.0d, T3.5a |
| Kill batch ingest worker giữa dải | silver không mất/trùng (đếm `dedup_key`) | T3.0b |
| Kill Spark driver giữa burst (checkpoint trên `s3a://`) | RTO; 0 alert trùng trong Postgres; số message trùng ở `alerts.v1` | T3.1, T4.1 |
| Stop Kafka 2 phút | listener không tiến con trỏ; stream tự phục hồi hay cần restart | T4.1, T4.3 |
| Stop MinIO 2 phút | luồng Real-time có sống không (G14) | T4.1 |
| Stop Postgres 2 phút | query Spark có chết không; replay sau khi lên lại | T4.1 |
| Binance trả 500 | `price_missing_total`; alert có bị bỏ lỡ không | T4.3 (RCA) |
| Nguồn thêm field lạ | ngưỡng `rejected_ratio` có dừng batch ingest không (G4) | T3.4 |
| Restart stream sau 30 phút chết | batch đầu không OOM (G16); lag hồi phục | T3.5a |
| Burst alert → Telegram | không 429 liên tục; CRITICAL đi trước | T4.5 |
| Backup/restore MinIO + Postgres | RPO/RTO thực tế so với §6 | T4.1 |
