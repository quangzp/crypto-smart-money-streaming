# Kế hoạch chịu lỗi dữ liệu — nhánh `feature/fault-tolerance`

> Tạo 2026-11-20 từ `dev_manh`. Môn Xử lý dữ liệu lớn ⇒ trọng tâm là **dữ liệu**. Khi bất kỳ chặng nào lỗi,
> dữ liệu phải **không mất, không trùng, không sai**, và **tính lại được**. HA hạ tầng (Kafka RF=3, MinIO EC:2,
> Cassandra RF=3) chỉ là nền độ bền lưu trữ, giữ nguyên, không mở rộng.
> Đối chiếu code `platform/` (Real-time), `batch/` (Batching), `docs/design/fault-tolerance.md` và kết quả chạy full 2026-11-19.

## 1. Lời hứa về dữ liệu (bất biến cần chứng minh)

| # | Bất biến | Phát biểu kiểm được |
|---|---|---|
| I1 | **Đầy đủ** | Mỗi dải block: `bản ghi nguồn = silver + quarantine` (không bản ghi nào biến mất im lặng) |
| I2 | **Duy nhất** | `count(*) = count(distinct dedup_key)` ở silver, gold alert, Cassandra, Postgres — dù nguồn/Kafka gửi trùng |
| I3 | **Tất định** | Chạy lại cùng đầu vào (khác tốc độ replay, có crash giữa chừng, rebuild từ raw/bronze) ⇒ gold **identical** (checksum) |
| I4 | **Không hạ cấp** | Một alert đã `final` không bao giờ quay về `provisional`; `retracted` có lý do |
| I5 | **Hội tụ Lambda** | Sau mỗi chu kỳ batch, mọi alert `provisional` đã đối soát thành `final` hoặc `retracted`; dashboard hiển thị bản `final` |
| I6 | **Khôi phục được** | Lỗi người (ghi đè, xoá bảng) hoặc mất lưu trữ ⇒ khôi phục về trạng thái trước sự cố, RPO đo được |

Mọi drill ở §5 kết thúc bằng một job kiểm I1–I6, không chỉ kiểm "service sống lại".

## 2. Đường đi của dữ liệu và cơ chế hiện có

```
Real-time (provisional):  Data API ─► poller ─► Kafka transfers.v1 ─► Spark stream ─► bronze Delta ─► silver/gold Delta ─► Cassandra ─► dashboard
                                                                                                └► gold alerts (CDF) ─► relay ─► alerts.v1 ─► notifier
Batching (final):         Data API v3 ─► raw zone (R2) ─► bronze Delta ─► silver ─► gold ─► Postgres ─► reconcile
```

| Chặng | Ngữ nghĩa | Cơ chế đã có | Đã kiểm? |
|---|---|---|---|
| Poller → Kafka | at-least-once | `acks=all` + idempotent producer; con trỏ (Redis) chỉ tiến sau `flush()` thành công; bản ghi hỏng → `transfers.v1.dlq` | test đơn vị |
| Kafka | bền | RF=3, min ISR=2, retention 30 ngày | drill 01/02 PASS |
| Kafka → bronze (stream) | exactly-once | checkpoint offset + Delta sink giao dịch theo batch | drill 09 chưa chạy |
| bronze → silver/gold (stream) | effectively-once | `foreachBatch` + `txnAppId`/`txnVersion` (Delta bỏ lô đã ghi), `new_rows` left-anti theo khoá, MERGE alert, tính lại theo ngày bị ảnh hưởng | `test_kill9_restart_recovers_exactly_once` (local FS) |
| Dữ liệu trễ / lệch thứ tự | | watermark 30 phút + `dropDuplicatesWithinWatermark` cho netflow 10 phút; refine tính lại cả ngày ⇒ gold đúng dù trễ | chưa có test |
| State | | RocksDB state store trong checkpoint | chưa đo |
| Mất offset Kafka | bỏ qua (`failOnDataLoss=false`) | batch bù | chưa có phát hiện |
| Gold alert → notifier | at-least-once + dedup | CDF + `bootstrap_boundary`; ledger + DLQ | `test_gold_row_to_discord_and_restart_dedup` |
| API → raw (batch) | at-least-once, idempotent | lease theo dải; tên file cố định `{from}-{to}/page-n` ⇒ ghi lại = ghi đè cùng nội dung; `complete` sau khi ghi xong | `test_crash_before_complete_replays_range_and_loses_nothing` |
| raw → bronze → silver | tất định | một writer bronze; silver MERGE `dedup_key`; quarantine có lý do; giá join `prices_daily` | rebuild identical đã kiểm (T3.0g) |
| silver → gold → Postgres | idempotent | MERGE/upsert, cấm hạ cấp `final → provisional` | |
| Sai sót nguồn | | reorg: `head − 2`, `retracted`; schema: `unexpected_field` → quarantine; sai giá: sửa bảng giá + dựng lại silver | reorg **chưa từng test** |
| Lỗi người | | Delta time travel / `RESTORE`; MinIO versioning; VACUUM giữ 168h | drill 10 chưa chạy |

## 3. Lỗ hổng dữ liệu

| # | Lỗ hổng | Bằng chứng | Vi phạm | Mức |
|---|---|---|---|---|
| D1 | **Lambda không hội tụ.** Real-time ghi Cassandra (+ Delta riêng); Batching publish `final` vào Postgres; dashboard chỉ đọc Cassandra; reconcile tìm `provisional` trong Postgres nhưng **không ai ghi provisional vào Postgres** ⇒ `final` không bao giờ sửa được số trên dashboard, reliability = null | `serving/repositories` chỉ có Cassandra; `platform/` không dùng Postgres; lần chạy 2026-11-19: reliability null | I5 | P0 |
| D2 | ~~**Hai bản cài đặt luật lệch nhau.**~~ (đã làm 2026-11-21, xem GĐ2) Silver/alert ở `platform/processing/common/gold.py` và ở `smbatch` là 2 codebase; cùng dữ liệu cho 2 alert (Real-time) và 1.271 alert (Batching) — chưa biết do phạm vi cửa sổ, severity hay sai | kết quả chạy 2026-11-19 | I5, I3 | P0 |
| D3 | **Không có kiểm tra đầy đủ tự động.** Không job nào đối chiếu số bản ghi nguồn ↔ bronze ↔ silver + quarantine theo dải | grep | I1 | P0 |
| D4 | (đã làm 2026-11-21, GĐ4) **Mất dữ liệu im lặng ở Real-time.** Một ví bị 422 làm poller dừng cả vòng (đã gặp); `failOnDataLoss=false` bỏ qua offset hết hạn mà không có metric | `poller.py`, `pipeline.py` | I1 (provisional) | P1 |
| D5 | (đã làm 2026-11-21, GĐ3) **Gold không nhất quán giữa các bảng.** Gold ghi nhiều bảng lần lượt, publish Postgres có thể dở dang ⇒ người đọc thấy `alerts` mới, `netflow` cũ | `fault-tolerance.md` §3 | I3 | P1 |
| D6 | (đã làm 2026-11-21, GĐ3) **Cổng chất lượng không chặn.** Tỉ lệ quarantine vượt ngưỡng (nguồn đổi schema) chỉ cảnh báo, batch vẫn publish | `rules/quarantine_monitor.py` | I1 | P1 |
| D7 | (đã làm 2026-11-21, GĐ3) **Một writer/bảng Delta trên R2 chưa được cưỡng chế.** `ALLOW_UNSAFE_RENAME` đúng chỉ khi một writer; hiện chạy tay, không có gì ngăn 2 người chạy cùng job | `bronze.py`, `spark.py` | I2, I3 | P1 |
| D8 | (đã làm 2026-11-21, GĐ5) **Raw zone là nguồn sự thật nhưng không được bảo vệ riêng.** Chưa xác minh R2 có versioning; không bản sao | `R2.md` | I6 | P1 |
| D9 | (đã làm 2026-11-21, GĐ4) Trùng / trễ / lệch thứ tự **chưa có test** ở stream: trùng trong cùng một lô, trễ quá watermark, block về không theo thứ tự | tests | I2, I3 | P1 |
| D10 | **Reorg chưa từng test** — mock không mô phỏng | `fault-tolerance.md` §2 | I4 | P2 |
| D11 | Checkpoint stream trên `s3a://` (MinIO) chưa kiểm crash giữa commit | G8 | I2 | P2 |

## 4. Kế hoạch

### GĐ1 — Bộ kiểm bất biến dữ liệu (nền cho mọi drill) · 2 ngày

**Đã làm 2026-11-20** — `batch/src/smbatch/verify/`:
- `invariants.py`: logic thuần.
- `sources.py`: đọc Delta qua delta-rs (local/R2) và Postgres.
- `cli.py`: chạy bằng `python -m smbatch.verify check|fingerprint|compare`.

| Check | Bất biến | Kiểm gì |
|---|---|---|
| `range_coverage` | I1 | Các dải `ingest_ranges` đã `done` nối liền từ `start_block`, không hở, không chồng |
| `ingest_vs_bronze` | I1 | `ingest_ranges.rows` = số dòng bronze phân biệt theo (dải, trang, vị trí); dải chưa nạp ⇒ PENDING |
| `bronze_accounted` | I1 | Mọi dòng bronze có ở silver (`tx_hash:log_index`) hoặc quarantine (`sha256(payload)` — khớp `sha2` của Spark) |
| `silver_unique`, `gold_*_unique` | I2 | Không trùng khoá ở silver, gold alerts, netflow, netflow_by_token |
| `fingerprint` + `compare` | I3 | Dấu vân tay gold theo partition (sắp theo khoá, không phụ thuộc thứ tự file) ⇒ so trước/sau sự cố |
| `served_matches_gold` | I4 | Kho phục vụ không giữ `provisional` cho alert gold đã chốt; không thiếu, không lệch trạng thái |
| `converged` | I5 | Không còn `provisional` có `block_time ≤ through_ts` (max `block_time` của silver) |

- Trạng thái mỗi check: PASS / FAIL / PENDING (pipeline chưa chạy tới) / SKIP (thiếu bảng).
- `check` thoát mã 1 khi có FAIL; `--report` ghi JSON; `--record` ghi bảng Postgres `data_checks`.
- Drill gọi `check` ở bước **verify**; drill có tính lại gold thì chụp `fingerprint` trước/sau rồi `compare`.
- Khi làm D1, `served_matches_gold`/`converged` đổi nguồn sang Cassandra `alerts_final`/`alerts`.

**Test:** `tests/test_verify_invariants.py` (logic thuần, 15 test) và `tests/test_verify_cli.py`:
- Silver job Spark thật ⇒ PASS, xoá một dòng ⇒ FAIL đúng dòng đó.
- CLI fingerprint/compare.
- Postgres: hở dải, hạ cấp, chưa đối soát.

**Đã chạy 2026-11-22 (DD12):** `verify check` trên cả `simulator.db` — I1, I2, I4, I5 PASS (`Doc/drills/data-drills.md`).

### GĐ2 — Lambda hội tụ (D1, D2) · 3–4 ngày

**D1 — đã chốt 2026-11-20: phương án C, bảng `final` riêng trong Cassandra.** Phạm vi đợt này là alert; netflow/metric làm sau D2.

**Đã làm 2026-11-20 (alert):**
- `schema.cql`: thêm `alerts_final` + `finalization_watermark`.
- `smbatch.serve.cassandra`: `CassandraServingStore` + `MemoryServingStore`.
- `smbatch.gold.finalize`: gold → `alerts_final`, provisional mồ côi → `retracted`, watermark ghi sau cùng, thêm 1 dòng `reconcile_runs`.
- `smplatform.serving.lambda_view.merge_alerts`: repository Cassandra/memory gộp, API trả `signal_state` + `finalized_through`; web hiện "tạm thời" / "đã rút lại".
- `smbatch.verify`: I4/I5 đọc Cassandra (`--serving`).

Test (`batch/tests/test_finalize.py`, `platform/tests/test_lambda_view.py`):
- Logic chốt + thống kê.
- Hội tụ ⇒ I4/I5 PASS.
- Chạy lại idempotent.
- Chết giữa lúc ghi ⇒ watermark giữ nguyên, chạy lại hội tụ.
- Stream ghi lại không hạ cấp.

Smoke trên Cassandra thật (keyspace tạm): schema, upsert, watermark, serving gộp — OK.

**Đã chạy 2026-11-22 (DD12):** `finalize` chốt 1.272 alert vào `alerts_final`, I5 PASS trên dữ liệu thật. `finalize` đã nằm trong `smbatch.pipeline.STEPS` (GĐ3).

Bối cảnh:
- Thiết kế gốc AD8 cho Real-time ghi `provisional` vào Postgres. Bản viết lại chuyển phục vụ sang Cassandra nên mối nối bị đứt.
- Hai luồng dùng chung khoá `tx_hash:log_index` (= `alert_id`), nên gộp được.

Thiết kế:
1. **Schema** (`serving/repositories/schema.cql`):
   - `alerts_final`: cùng khoá với `alerts` (`(day), ts, tx_hash, log_index`), thêm `signal_state` (`final` | `retracted`), `retract_reason`, `severity`, `run_id`, `finalized_at`.
   - `finalization_watermark (stream PRIMARY KEY, through_ts, run_id, updated_at)`.
2. **Batch ghi** — module mới `smbatch.serve.cassandra` (cassandra-driver Python, `LOCAL_QUORUM`):
   - Sau `publish`, upsert alert `final` từ gold Delta. `reconcile` ghi thêm `retracted` vào `alerts_final`.
   - **Cuối cùng** mới tiến `finalization_watermark` — dấu commit. Batch chết giữa chừng ⇒ mốc không tiến; mọi thao tác là upsert nên chạy lại an toàn.
3. **Serving gộp** (repository Cassandra), với mỗi ngày đọc 2 partition:
   - Có bản trong `alerts_final` ⇒ dùng bản đó (`retracted` ẩn hoặc hiện nhãn "đã rút lại").
   - Không có ⇒ hiện `provisional`, kèm nhãn "tạm thời".
   - API trả thêm `through_ts` để UI biết khoảng đã chốt.
4. **Reconcile** đọc `provisional` từ Cassandra `alerts` (ngày ≤ `through_ts`) thay vì Postgres; vẫn ghi `reconcile_runs` vào Postgres.
5. **Real-time không đổi.** Stream vẫn ghi lại `alerts` thoải mái: tách bảng nên **không bao giờ hạ cấp** (I4 đúng theo cấu trúc), và không phụ thuộc Postgres.

Kết quả và AC:
- Postgres còn vai trò kho phân tích (`alerts`, `netflow`, `reconcile_runs`).
- **AC:**
  - Sau một chu kỳ batch, mọi alert `provisional` ở ngày ≤ `through_ts` có bản trong `alerts_final` (I5).
  - Reliability % và recall Real-time có số thật.
  - Kill batch giữa lúc ghi Cassandra ⇒ watermark giữ nguyên; chạy lại ⇒ identical.

**D2.** Kiểm tương đương giữa hai bản cài đặt:
- Tạo một bộ dữ liệu chuẩn (golden dataset): cửa sổ block cố định gồm các kịch bản synthetic ①–④ và một lát dữ liệu thật.
- Chạy cả hai luồng trên bộ đó và so tập alert `(alert_id, severity)`.
- Lệch phải được giải thích (ví dụ Real-time chỉ thấy dữ liệu từ lúc bắt đầu chạy) hoặc sửa cho khớp.
- Đưa phép so này thành test CI.

**D2 — đã làm 2026-11-21, Batching là chuẩn.** So từng điều kiện của hai luật:

| Khác biệt | Real-time trước | Batching (chuẩn) | Xử lý |
|---|---|---|---|
| Mốc CRITICAL | `CRITICAL_USD = 10M` hard-code | `absolute_critical_usd = 5M` (`config/gold.yaml`, AD8-2) | **Sửa:** Real-time đọc `config/gold.yaml` (`infra.config.alert_bands`) |
| Nhãn tay | không đọc | `manual_labels.yaml` thắng seed | **Sửa:** `load_registry` gộp nhãn tay, nhãn tay thắng |
| Ví deposit suy ra | tỉ lệ ≥ 90% vào một sàn (job `wallets`, trễ 1 chu kỳ) | ≥ N lần chuyển tiếp trong T giờ, as-of | Giải thích: `deposit_label` |
| Severity theo z-score | không có baseline | `adaptive_zscore` | Giải thích: `adaptive_zscore` |
| Giá | `value_usd` trong bản tin nguồn | `prices_daily` | Giải thích: `price_source` (lệch > 0,5%) |
| Phạm vi dữ liệu | từ lúc stream chạy; mất offset | toàn dải ingest; quarantine | Giải thích: `realtime_not_seen` / `batch_not_seen` |
| Ngưỡng alert, loại nội bộ, đích sàn | 1M, `entity_name`, `CEX`/`CEX_DEPOSIT` | 1M, `entity_key` (chuẩn hoá từ `entity_name`, 1:1), `CEX` | tương đương |

- `smbatch.verify.parity`: phân loại mỗi chỗ lệch (`severity_diff` / `only_batch` / `only_realtime`) theo nguyên nhân trên; còn `unexplained` ⇒ FAIL.
- `python -m smbatch.verify parity --realtime-lake <LAKE_ROOT>`: chạy trên hai lake thật (gold alerts hai luồng + silver để giải thích).
- Test `batch/tests/test_parity.py` (CI): chạy **cả hai bản luật** trên silver chuẩn ①–④ ⇒ 3/3 alert khớp; thiếu nhãn deposit ⇒ chỉ `only_batch/deposit_label`; mốc 10M cũ ⇒ FAIL (2 lệch severity) — chứng minh phép so bắt được luật trôi.

**Đã chạy 2026-11-22 (DD12):** `parity` trên dữ liệu thật PASS: 2 alert khớp, 1.270 alert chỉ có ở Batching **đều do `deposit_label`** (đích là ví deposit suy ra; hai heuristic khác nhau, nhãn Real-time trễ một chu kỳ), 0 `unexplained`. Giả thuyết cũ `realtime_not_seen` sai: lần này poller đủ dữ liệu (silver Real-time 804.916 ≈ batch 805.150). Muốn Real-time báo sớm các alert này thì phải đưa nhãn deposit vào Real-time — việc tính năng, ngoài phạm vi chịu lỗi.

**AC:** sau một chu kỳ batch, I5 PASS; reliability % và recall Real-time có số thật thay vì null.

### GĐ3 — Batching đúng dưới lỗi (D5, D6, D7) · 3 ngày

- **Điều phối:** DAG Airflow `smart_money_batch` gồm prices → ingest → bronze_loader → silver → gold → publish → reconcile → **verify**.
  - `retries=3`. Mọi bước đều idempotent nên retry an toàn.
  - `max_active_runs=1` + pool 1 slot cho mỗi bảng Delta ⇒ **cưỡng chế một writer** (D7).
  - Local: `scripts/local-pipeline.sh` chạy cùng thứ tự, dừng ở bước lỗi.
- **Gold nhất quán (D5):**
  - Mọi bảng gold ghi `source_silver_version`.
  - `publish` chỉ chạy khi mọi bảng cùng version.
  - Publish Postgres trong **một transaction** (COPY vào bảng tạm ⇒ `INSERT … ON CONFLICT` ⇒ commit).
- **Cổng chất lượng (D6):** quarantine vượt ngưỡng ⇒ silver thoát mã khác 0 ⇒ DAG dừng trước gold. Muốn cho qua thì dùng cờ `--accept-quarantine` có ghi log.
- **R2:** cấu hình retry/timeout cho S3A và delta-rs. Kiểm R2 có hỗ trợ conditional write không; có thì bật `AWS_CONDITIONAL_PUT` thay cho `ALLOW_UNSAFE_RENAME`.

**Đã làm 2026-11-21.** Thiết kế đổi so với dự kiến ở hai chỗ (ghi rõ lý do):

| Việc | Cách làm | Vì sao khác dự kiến |
|---|---|---|
| Thứ tự chu kỳ | `smbatch.pipeline.STEPS`: prices → ingest → bronze → silver → **gate** → gold → publish → **finalize** → verify (`--with-parity` thêm D2). `python -m smbatch.pipeline run [--from X] [--retries N]`; `scripts/local-batch.sh` (container `spark-job`, hoặc `HOST=1`) | `reconcile` (Postgres) được `finalize` (Cassandra, D1) thay; `local-pipeline.sh` đã là script của platform nên đặt tên khác |
| DAG | `platform/dags/smart_money_batch.py`: `KubernetesPodOperator` mỗi bước, image `var smbatch_image`, Secret `smbatch-env`; `retries=3` backoff, `gate` không retry; `max_active_runs=1`; bước ghi lake vào pool `lake_writer` 1 slot. Test kiểm DAG khớp `STEPS` | — |
| Một writer/bảng (D7) | `smbatch.lakelock`: advisory lock Postgres theo từng bảng, giữ suốt job (prices, bronze, silver, gold, gate accept). Bận ⇒ thoát 75 (retry được). Tiến trình chết ⇒ Postgres tự nhả | Pool Airflow không chặn được người chạy tay; khoá ở job thì chặn mọi đường |
| Cổng chất lượng (D6) | Silver ghi một dòng `quality_runs` mỗi lượt có dữ liệu (`PASS`/`BLOCKED`). Bước `gate` và chính job gold đọc dòng mới nhất (theo `seq`), `BLOCKED` ⇒ thoát 3. Mở: `smbatch.verify gate --accept-quarantine --note "..."` (dòng `ACCEPTED`, lưu ghi chú) | Dự kiến silver thoát lỗi — nhưng retry silver (không dữ liệu mới) sẽ thoát 0 và **lách cổng**. Ghi trạng thái vào bảng thì chạy lại vẫn bị chặn |
| Gold nhất quán (D5) | Gold đọc silver `versionAsOf` cố định; ghi `<gold>/_manifest` **sau cùng** (version silver, min/max `block_time`, version từng bảng gold, `seq`). `publish` đọc từng bảng AS OF manifest và ghi Postgres trong **một** transaction + sổ `gold_publish`. `finalize` và `verify` I4/I5 dùng `through_ts` của snapshot | Thay cột `source_silver_version` trên mọi bảng bằng một manifest: không đổi schema gold, đọc AS OF được cả khi gold lượt sau đang ghi dở. Sửa luôn lỗi: `finalize` lấy `through_ts` của silver *hiện tại* ⇒ rút lại nhầm alert gold chưa xét |
| R2 | delta-rs: `timeout` 120s, `connect_timeout` 10s, `max_retries` 10, `retry_timeout` 300s (`LAKE_*`); đã thử: endpoint chết ⇒ dừng sau đúng số retry. `LAKE_CONDITIONAL_PUT=etag` ⇒ commit bằng conditional PUT, bỏ unsafe rename. S3A: `retry.limit`, `attempts.maximum`, `throttle`, timeout (`S3A_*`) | Chưa thử conditional PUT trên R2 thật ⇒ để opt-in; Spark (S3SingleDriverLogStore) vẫn cần khoá D7 |

Kèm theo: image `platform` và `spark-jobs` đặt `GOLD_CONFIG`/`MANUAL_LABELS` (sót từ D2: trong image `smplatform` không tìm thấy `config/` theo đường dẫn tương đối).

Test `batch/tests/test_batch_fault_tolerance.py` + `test_gold_transform.py`: khoá (job thứ hai bị chặn, tự nhả khi chết); cổng (chặn, chạy lại không lách, cần `--note`, gold từ chối); silver thật với nguồn hỏng ⇒ `BLOCKED`; manifest ghim version, chọn theo `seq` khi đồng hồ lệch; publish lỗi giữa chừng ⇒ rollback, không publish dòng ngoài snapshot; `finalize` không rút lại alert sau snapshot; runner dừng ở bước lỗi, retry lỗi tạm, không retry cổng; DAG khớp runner.

**Còn lại:** chạy DAG trên cluster thật (cần Secret `smbatch-env`, Variable `smbatch_image`, pool `lake_writer`); thử `LAKE_CONDITIONAL_PUT=etag` trên R2.

### GĐ4 — Real-time đúng dưới lỗi (D4, D9, D11) · 2–3 ngày

- **Poller:** 4xx không retry, không tính vào breaker. Ví lỗi bị tạm bỏ, kèm metric `poller_address_skipped_total`; các ví khác vẫn chạy.
- **Phát hiện mất offset:** listener so `startOffset` của lô với `endOffset` lô trước ⇒ metric `stream_offsets_skipped_total` và log dải block bị bỏ (batch bù, D1 làm cho việc bù hiện lên dashboard).
- **Test stream** (Spark local, `SOURCE=files`):
  - Trùng trong cùng một lô và giữa hai lô ⇒ I2.
  - Block về lệch thứ tự ⇒ gold giống lúc về đúng thứ tự (I3).
  - Bản ghi trễ hơn watermark ⇒ netflow 10 phút bỏ (có đếm), gold theo ngày vẫn đúng.

**Đã làm 2026-11-21 (D4, D9; D11 để GĐ6 — cần MinIO + kill thật):**

| Việc | Cách làm |
|---|---|
| Gốc lỗi 19/11 | `DataApiClient` tính mọi lỗi vào circuit breaker ⇒ 5 lần 422 của **một** ví mở mạch ⇒ `CircuitOpenError` ⇒ `break` ⇒ mọi ví khác của shard dừng |
| Breaker / retry | `infra.resilience`: `is_client_error` (4xx trừ 429) và `is_service_failure` (mạng, 5xx, 429). Breaker chỉ đếm lỗi dịch vụ; tenacity chỉ thử lại lỗi dịch vụ (trước đây không thử lại 5xx) |
| Poller | Ví bị 4xx: bỏ tạm có backoff (`ADDRESS_SKIP_BASE_S` 60s, gấp đôi, tối đa `ADDRESS_SKIP_MAX_S` 3600s), cursor không tiến ⇒ thử lại đúng từ chỗ dừng. Metric `poller_address_skipped_total{status}`, `poller_addresses_skipping`. 5xx vẫn mở mạch (bảo vệ nguồn). Metric Prometheus đăng ký một lần mỗi tiến trình |
| Mất offset | `MetricsListener` → `record_data_loss`: mỗi lô so Σ(endOffset − startOffset) với `numInputRows` (producer idempotent, không transaction ⇒ một offset = một bản ghi). Thiếu ⇒ `stream_offsets_skipped_total{query,topic}` + log dải offset (không biết được block của bản đã bị Kafka xoá; Batching bù, D1 hiện bản bù lên dashboard). Kèm `stream_late_rows_dropped_total` từ `numRowsDroppedByWatermark` |
| Netflow 10 phút | Tách `pipeline.netflow_10m()` để test |

Thay đổi so với dự kiến: không so `startOffset` lô này với `endOffset` lô trước — khi `failOnDataLoss=false` Spark vẫn ghi `startOffset` = `endOffset` lô trước rồi mới nhảy qua phần đã mất, nên phải so số offset với số dòng.

Test `platform/tests/test_stream_faults.py`: ví 422 không chặn 7 ví khác và breaker giữ `closed`, backoff 60s → 120s, cursor không tiến; 5xx vẫn mở mạch; phân loại lỗi; phát hiện thiếu offset (Kafka) và bỏ qua nguồn Delta; listener đếm offset mất + dòng trễ; Spark: trùng trong lô và giữa lô ⇒ silver/alert duy nhất và giống chạy một lần (I2); đến lệch thứ tự ⇒ gold identical (I3); stream file thật hai lượt `availableNow` ⇒ bản trễ quá watermark bị loại, được đếm, netflow 10 phút không đổi.

Kèm theo: test Spark của platform trước đây luôn SKIP trên Windows (`JAVA_GATEWAY_EXITED`) — `conftest.build_test_spark` dùng cache `~/.smbatch` như test batch nên giờ chạy được; lộ ra `test_late_transfer_updates_old_day_and_reserve` phụ thuộc múi giờ máy (datetime naive) ⇒ đã sửa.

**Đã kiểm 2026-11-22 (DD8):** Kafka thật, `retention.ms=1000` khi stream dừng ⇒ log 478 offset bị bỏ + `stream_offsets_skipped_total`, stream chạy tiếp; DD8-I5: Batching lấp lại (I5 PASS).

### GĐ5 — Khôi phục (D8, I6) · 2 ngày

| Dữ liệu | Cách khôi phục | RPO |
|---|---|---|
| raw zone (nguồn sự thật) | Token ghi tách riêng; bản sao định kỳ sang bucket thứ 2 nếu R2 không có versioning | 24h |
| bronze/silver/gold Delta | Dựng lại từ raw (tất định, I3) hoặc `RESTORE … VERSION AS OF` trong cửa sổ VACUUM 168h | 0 |
| Checkpoint stream | Mất ⇒ `REBUILD=1` dựng lại silver/gold từ bronze | 0 |
| Kafka quá retention | Real-time bỏ qua (D4); Batching bù | 0 ở `final` |
| Postgres (standalone, đã chốt) | `pg_dump` hằng ngày; phần `final` tính lại từ gold | 24h → 0 sau khi publish lại |

**Runbook** `Doc/DR.md`, mỗi mục kèm lệnh và thời gian đo được:
- Ghi đè nhầm bảng gold.
- Xoá thư mục bảng.
- Mất checkpoint.
- Sửa luật hoặc giá ⇒ dựng lại.

**Đã làm 2026-11-21:**
- `smbatch.recover` (delta-rs, không cần Spark; lệnh ghi giữ khoá D7, in thời gian chạy):
  - `restore-gold [--previous | --run-id]`: đưa ba bảng gold về đúng version trong manifest (GĐ3) bằng `RESTORE` (commit mới, lịch sử còn ⇒ hoàn tác được), rồi ghi manifest `restore:<run_id>` ⇒ `publish`/`finalize`/`verify` đọc đúng trạng thái đã khôi phục.
  - `restore --table --version`, `history --table`.
  - Thư mục bảng bị xoá ⇒ báo rõ time travel không cứu được, chỉ lệnh dựng lại (thoát 2).
  - `backup-raw`: sao lưu tăng dần raw zone sang nơi khác (copy file chưa có / khác kích thước); `--verify` so SHA-256 từng file (thoát 1 nếu thiếu/hỏng).
  - `rebuild-bronze`: nạp lại mọi dải `done` từ raw vào bronze mới.
- `scripts/pg-backup.sh dump | restore | prune`: `pg_dump -Fc` (ghi `.part` rồi đổi tên — không có bản dở).
- Runbook `Doc/DR.md`: 9 tình huống, mỗi mục có dấu hiệu / lệnh / kiểm bằng `smbatch.verify`, bảng RPO/RTO.
- Số đo (local): `restore-gold` 3 bảng × 200k dòng **0,08 s**, dấu vân tay sau khôi phục khớp 100%; `backup-raw` 500 trang lần đầu 0,6 s, chạy lại 0,05 s, `--verify` 1,4 s.

Test `batch/tests/test_recover.py`: ghi đè gold ⇒ restore ⇒ dấu vân tay = trước sự cố (I3/I6) và manifest mới khớp version; `--previous` / `--run-id`; xoá thư mục ⇒ thoát 2 kèm hướng dẫn; restore một bảng + history; backup tăng dần, verify bắt file hỏng cùng kích thước và file thiếu; rebuild bronze cùng dòng theo (dải, trang, vị trí) (cần Postgres).

Phát hiện khi làm: `pyarrow` mặc định `compression='detect'` theo đuôi `.gz` ⇒ trên S3/R2 `RawZone.save_page` nén **hai lần** (gzip của mình + pyarrow) và `read_page` giải một lần của pyarrow rồi một lần của mình — đọc/ghi vẫn khớp nhau nên không mất dữ liệu, nhưng object trên R2 khác định dạng file local. Chưa sửa (đổi sẽ cần chuyển đổi raw cũ); `backup-raw` copy nguyên byte và băm với `compression=None` nên không bị ảnh hưởng.

**Còn lại:** đo `rebuild-bronze` và dựng lại silver/gold trên dữ liệu thật; kiểm R2 có object versioning không; đưa `backup-raw` + `pg-backup.sh dump` vào lịch (DAG); drill DD10 (GĐ6) dùng runbook này.

### GĐ6 — Drill dữ liệu (bằng chứng) · 3–4 ngày

Tiêm lỗi bằng một **proxy lỗi** đặt trước Data API (không sửa simulator, giữ ranh giới AD1). Proxy có thể trả 500/422, làm chậm, gửi trùng trang, đảo thứ tự, thêm field lạ. Kết hợp `/control/seek` (tua lùi) và `/control/speed` của simulator.

| # | Lỗi tiêm | Bất biến kiểm |
|---|---|---|
| DD1 | `kill -9` poller giữa burst 100× | I1 (`final`), I2 |
| DD2 | `kill -9` driver stream giữa `foreachBatch` (checkpoint trên `s3a://`) | I2, I3 |
| DD3 | Kill job batch ở từng bước (ingest, bronze_loader, silver, gold, publish) rồi chạy lại | I1, I2, I3 |
| DD4 | Nguồn gửi trùng trang + tua lùi 500 block (`seek`) | I2 |
| DD5 | Block về lệch thứ tự + trễ quá watermark | I3 (gold theo ngày), đếm bản ghi trễ |
| DD6 | Nguồn thêm field lạ cho 20% bản ghi | quarantine có lý do; cổng chặn publish; I1 |
| DD7 | Bảng giá thiếu một ngày ⇒ sửa giá ⇒ dựng lại silver | I1 (quarantine `missing_price` → silver), I3 |
| DD8 | Stream chết lâu hơn retention Kafka (retention ngắn trong drill) | metric offset bị bỏ; I5: batch bù và dashboard hiện `final` |
| DD9 | Mô phỏng reorg: block đã thấy ở Real-time biến mất ở bản chốt | I4: `retracted` + lý do `source_missing` |
| DD10 | Ghi đè nhầm gold + xoá thư mục bảng | I6 (khôi phục bằng time travel / versioning) |
| DD11 | Replay cùng cửa sổ ở 10×, 100×, 400× | I3 identical |
| DD12 | Đối chiếu Lambda sau một chu kỳ đầy đủ | I5; reliability %, recall Real-time |

Drill hạ tầng có liên quan dữ liệu được chạy lại kèm bước verify: **01** (không mất bản ghi đã ack), **07** (MinIO mất quorum ghi giữa stream), **09** (exactly-once), **10** (khôi phục lakehouse). Các drill còn lại (Redis, Hive, Cassandra CAP, mất node) để phần hạ tầng, không ưu tiên.

Theo quy ước nhóm: mỗi drill chạy trên cửa sổ nhỏ; chạy **dữ liệu thật đúng một lần** ở cuối (DD1, DD2, DD11, DD12 trên `simulator.db`).

**Đã làm 2026-11-22 (phần không cần Docker — Docker Desktop đang hỏng):**

| Việc | Cách làm |
|---|---|
| Proxy lỗi (đã chốt: tự viết) | `simulator.faultproxy` (FastAPI): lỗi HTTP, chậm, trùng bản ghi, gửi lại trang (`next_cursor` trỏ về chính trang, mỗi trang một lần), đảo thứ tự, field lạ, giấu dải block (reorg). Điều khiển `GET/PUT /_proxy/faults`, `/_proxy/stats`, `/_proxy/reset`; lọc theo `paths`; `seed` ⇒ lỗi lặp lại được. Không sửa simulator (AD1) |
| Bộ drill offline | `python -m smbatch.drills run`: simulator thật (đọc `simulator.db`) + proxy trong tiến trình → `BatchIngestWorker`/`DataApiClient` thật → raw → bronze → job silver/gold thật (Spark, tiến trình con, giết bằng `taskkill /T /F` ≈ `kill -9`) → `verify`. Postgres thay bằng `InMemoryRangeStore`, khoá ghi tắt. Mỗi drill một lake, so dấu vân tay silver + gold với làn sạch; kết quả nối `Doc/drills/results.md` (`local-offline`) |
| Kết quả | DD3, DD4, DD5, DD6, DD7, DD10, DD11 **PASS** trên 6000 block cuối của `simulator.db` (bảng + số đo: `Doc/drills/data-drills.md`) |
| Lỗi tìm ra | Lượt đầu DD3 FAIL: gold cộng tiền bằng double ⇒ silver chạy lại (chia file khác) cho netflow lệch chữ số cuối ở 940/5566 dòng ⇒ vi phạm I3. Sửa: tổng tiền gold (netflow, baseline) cộng bằng `decimal(38,18)` (`rules.transform.exact_sum_usd`), kèm test hồi quy |

Thay đổi so với dự kiến:
- DD11 không đổi tốc độ simulator. Với Batching, tốc độ phát chỉ đổi cách dữ liệu được cắt (dải, trang, lô), nên drill cắt trực tiếp: dải 250/1000/2000, trang 200/1000/5000, micro-batch 2/4/tất cả.
- Cửa sổ drill là 6000 block cuối: cả `simulator.db` chỉ có 2 giao dịch FUND_MM → CEX (nhãn seed) ≥ 1M USD, đều ở cuối; cửa sổ khác cho 0 alert.

Test: `simulator/tests/test_faultproxy.py` (chuyển tiếp nguyên vẹn, lỗi chỉ trên `paths`, gửi lại trang không mất bản ghi và không lặp vô hạn, tất định theo seed, giấu block, API điều khiển); `batch/tests/test_drills.py` (nguồn lỗi ⇒ bronze trùng nhưng I1 PASS, block bị giấu, ghi `results.md`); `test_gold_transform.py::test_netflow_sums_do_not_depend_on_row_order`.

**Đã làm 2026-11-22 (Docker) — drill Real-time:** `python -m smplatform.drills run` (chạy trong WSL), dựng Kafka + Cassandra + Redis, simulator + poller thật, stream `pipeline` thật ở `AVAILABLE_NOW` (xử lý hết Kafka rồi dừng ⇒ so được giữa các lượt). Không chạy relay/notifier.

| # | Kết quả | Bằng chứng |
|---|---|---|
| DD1 | PASS | poller `kill -9` ở head 26178684, chạy lại ⇒ 3581 bản ghi Data API đều có trên Kafka (3557 valid + 24 DLQ), 19 bản trùng do gửi lại (được phép) |
| DD2 | PASS | driver `kill -9` giữa ingest và sau commit silver (trước gold) ⇒ silver 3557 dòng duy nhất, 2 alert; silver + 3 bảng gold Delta + 5 bảng Cassandra identical với làn sạch — kiểm luôn bản sửa decimal của `netflow_10m` |
| DD8 (phần Real-time) | PASS | `retention.ms=1000` khi stream dừng ⇒ chạy lại thoát 0, log `478 offset Kafka bị bỏ … dải {...}` + `stream_offsets_skipped_total` |

Test: `platform/tests/test_drills.py`. Batch: 61 test Postgres (7 file) PASS với Postgres thật.

**Đã làm 2026-11-22 (Docker) — drill chu kỳ batch:** `python -m smbatch.drills_docker run` (Windows, venv gốc): CLI thật của luồng Batching (`batch_ingest_cli`, `bronze_loader_cli`, `silver.job`, `gold.job`, `gold.publish`, `gold.finalize`, `verify check`) trên Postgres (DB `smart_money_drills`, khoá ghi bật) + Cassandra. Điểm `kill -9` của loader và publish được ghim bằng `LOCK TABLE` từ kết nối khác (job treo đúng ở INSERT cần kiểm), thay vì đoán thời điểm.

| # | Kết quả | Bằng chứng |
|---|---|---|
| DD8-I5 | PASS | sau DD8 Real-time bỏ lỡ cả 3 alert; `finalize` từ gold sạch ⇒ `alerts_final` 3 bản `final` (không `provisional_severity`); I4 + I5 PASS |
| DD3-PG | PASS | ingest chết khi 1 dải `leased` ⇒ làm lại sau lease; loader chết sau ghi bronze, trước `bronze_loads` ⇒ nạp lại (bronze 4058 = silver 3562 + quarantine 22 + bản trùng); publish chết giữa transaction ⇒ Postgres 0/0, chạy lại 2/1; I1, I2, I4, I5 PASS |
| DD9 | PASS | giấu block 26181892 trên `/v3` ⇒ alert CRITICAL Real-time đã thấy thành `retracted` / `source_missing` trong `alerts_final`; I4 PASS |

Lượt đầu DD3-PG FAIL ở kỳ vọng "có dải làm lại nhờ lease" — lỗi canh giờ của drill (giết đúng lúc giữa hai dải, không có lease dở); sửa điều kiện giết thành "≥ 3 dải done **và** một dải đang leased".

**Đã làm 2026-11-22 — DD12 (dữ liệu thật):** Real-time `smplatform.drills seed --full` (808.584 bản ghi Kafka, silver 804.916, 2 alert) + `smbatch.drills_docker run DD12` (silver 805.150, quarantine 1.384, 1.272 alert, chu kỳ 615 s). `verify check` I1/I2/I4/I5 PASS; `parity` PASS, 1.270 chỗ lệch đều `deposit_label`.

**Còn lại:**
- **Chưa chạy (2026-11-22):** drill hạ tầng 01, 07, 09, 10 kèm verify. Lý do: cụm kind HA (1+3 node) cần ~16–18 GB RAM trong Docker, máy dev chỉ 23,7 GB và WSL giới hạn 10 GB (lần chạy tải nặng hôm nay đã làm WSL treo). Phần chịu lỗi dữ liệu có đủ bằng chứng qua DD1–DD12; 4 drill này là bằng chứng HA hạ tầng (replication Kafka, quorum MinIO, Spark Operator restart, versioning MinIO), chạy sau trên GKE (`ENV_NAME=prod ./scripts/drills/run-all.sh 01 07 09 10`) hoặc kind khi đủ RAM.

**Lưu ý cho team — nhãn deposit ở Real-time (DD12):** Real-time không tự suy ví deposit; stream chỉ đọc `gold/deposit_addresses` do job `smplatform/processing/batch/wallets.py` ghi. Trên cluster job này **đã có lịch** (DAG `smart_money_daily`, task `gold_wallets`, 01:30 hằng ngày) ⇒ nhãn trễ tới ~1 ngày và trống trước lần chạy đầu sau triển khai. Ở local không có Airflow, `local-streaming.sh`/`smplatform.drills` không gọi `wallets` ⇒ DD12 chạy Real-time không có nhãn deposit (2 so với 1.272 alert của Batching; đủ ở `alerts_final` nhờ `finalize`); demo local thì chạy tay `python -m smplatform.processing.batch.wallets`. Việc để sau (tính năng, không thuộc chịu lỗi): Real-time dùng chung nhãn deposit của Batching. Chi tiết: `Doc/drills/data-drills.md` mục DD12.

**Đã sửa thêm 2026-11-22 — Real-time cùng lỗi cộng double:** `smplatform.processing.common.rules.exact_sum` (decimal(38,18) rồi về double). Áp dụng cho:
- metric giờ/ngày (`gold.flows`), `whale_ratio`, `dump_totals`;
- netflow 10 phút trên luồng (`pipeline.netflow_10m`);
- ngưỡng suy ra địa chỉ deposit (`labels.infer_deposits`).

Test `test_gold_spark.py::test_flow_sums_do_not_depend_on_row_order` FAIL trên code cũ, PASS trên code mới. `reserve` (tổng cộng dồn theo `ts`, thứ tự cố định) và phân tích ví ở `processing/batch/` không đổi.

**Khi deploy:** buffer tổng của query `netflow_10m` đổi kiểu (double → decimal) ⇒ state cũ không đọc được. Phải xoá checkpoint `<CHECKPOINTS>/stream/netflow_10m` (hoặc chạy `REBUILD=1`). Query đọc lại Kafka từ `earliest` trong retention; điểm netflow ghi vào Cassandra `metric_points` (upsert theo khoá) nên chạy lại không trùng.

## 5. Thứ tự

```
GĐ1 bất biến ──► GĐ2 Lambda hội tụ ──► GĐ3 Batching ──┐
                                   └─► GĐ4 Real-time ──┴─► GĐ5 khôi phục ──► GĐ6 drill + 1 lần dữ liệu thật
```

GĐ1 làm trước vì mọi drill cần nó để chấm PASS/FAIL. GĐ2 là lỗ hổng lớn nhất về mặt dữ liệu: không có nó thì kiến trúc Lambda chưa thực sự hoạt động. Mỗi việc là 1 commit/PR nhỏ kèm test.

## 6. Cần nhóm quyết

1. ~~**D1, cách hội tụ Lambda**~~ — **đã chốt 2026-11-20: phương án C** (bảng `alerts_final` + `finalization_watermark` trong
   Cassandra, serving gộp ưu tiên `final`). Loại B vì đưa Postgres standalone vào đường Real-time; loại A vì dashboard
   phụ thuộc 2 kho.
2. ~~**D2:** khi hai luồng lệch, sửa bên nào?~~ — **đã chốt 2026-11-21: Batching là chuẩn**; Real-time chỉnh theo.
3. **Proxy lỗi cho GĐ6:** tự viết (FastAPI, ~150 dòng) hay dùng Toxiproxy (chỉ làm được lỗi mạng, không làm được trùng hay đảo thứ tự)? Đề xuất: **tự viết**.
4. Đã chốt 2026-11-20: Postgres giữ standalone + `pg_dump`.
