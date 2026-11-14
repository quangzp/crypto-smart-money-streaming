# Gold Modeling — silver → gold (AD8 2026-10-13 · cập nhật AD9/AD10 2026-10-14)

> Thiết kế layer gold theo `plan.md` (T2.4, T3.1–T3.3, T4.6–T4.7), `BUSINESS.md` §3–§4/§7,
> `architecture.md` §3/§9.2/§10. Quyết định ở §6. Code hiện có:
> `batch/src/smbatch/rules/` (rule + schema + config, dùng chung 2 luồng) ·
> `batch/src/smbatch/gold/` (T2.4 — batch job + GE suite).
>
> **Cập nhật 2026-10-14:** gold là đầu ra **duy nhất của luồng Batching** — chỉ batch ghi;
> stream **không ghi** gold và **chỉ đọc** nhóm bảng tham chiếu (§1B). Bản `provisional`
> chỉ nằm ở kho phục vụ (Postgres). Trạng thái tín hiệu trong gold: `final` | `retracted`.
> Mục đánh dấu *(chưa code)* là thiết kế đích — T2.4 hiện mới hiện thực §1A ở dạng tối thiểu.
>
> **Nguồn dữ liệu của gold (2026-10-14 (2), `architecture.md` §10.5):** silver ← bronze ← **batch
> ingest** kéo `/v3/transfers` **đã chốt** (`head − N`, N mặc định 2). Bản `provisional` của stream lại
> đến từ **kênh đẩy websocket** (chưa chốt). Gold (`final`) và `provisional` vì vậy đi từ **hai luồng thu
> thập độc lập** — đối soát giữa chúng là phép đo thật.

## 0. Vị trí của gold trong kiến trúc

```
silver ─► Spark batch ─► GOLD ─┬─► (A) Kết quả final ──► Postgres (ghi đè final / retracted)
                               ├─► (B) Bảng tham chiếu ─► Spark Streaming (đọc định kỳ, broadcast)
                               └─► (C) Phân tích ──────► Postgres + báo cáo   [bài toán 3 — làm sau]
```

| Bảng (`s3://lakehouse/lake/batch/gold/…`) | Nhóm | Batch ghi | Stream đọc | Postgres nhận | Task |
|---|---|---|---|---|---|
| `alerts` | A | ✓ | ✗ | ✓ `final` / `retracted` | T2.4 → T3.3c |
| `netflow`, `netflow_by_token` | A | ✓ | ✗ | ✓ `final` / `retracted` | T2.4 → T3.3c |
| `label_registry` | B | ✓ | ✓ | tùy chọn (hiển thị tên) | T3.3a |
| `baseline` | B | ✓ | ✓ | ✗ | T3.3b |
| `prices`, `alpha`, `threshold_sweep` | C | ✓ | ✗ | ✓ hit-rate tổng hợp | T4.6, T4.7 |

Không lưu cột wall-clock trong gold (row deterministic — AC T3.2). Lineage dùng
`source_silver_version` (version Delta của silver mà batch đã đọc) — deterministic với cùng input.

## 1A. Kết quả final — bài toán 1 & 2

### 1A.1. `g_alerts` — Bài toán 1, event-level

Grain: 1 row = 1 transfer khớp rule. Rule (BUSINESS §3.2):
`from_entity_type = FUND_MM ∧ to_entity_type = CEX ∧ value_usd ≥ threshold_usd`
∧ `from_entity_key ≠ to_entity_key` (loại nội bộ). `CEX` gồm cả **deposit address**
(§1B.1 — đúng định nghĩa "Hot/Deposit Wallets" BUSINESS §2.1).

| cột | kiểu | ghi chú |
|---|---|---|
| alert_id | string | MERGE key = `dedup_key` silver → idempotent; trùng khóa với bản `provisional` ở Postgres |
| tx_hash, log_index | string, long | trace về silver/bronze |
| block_time, date | long, string | event-time; partition `date` |
| from_address, from_entity_key, from_entity_name | string | phía FUND_MM |
| to_address, to_entity_key, to_entity_name | string | phía CEX (hot wallet hoặc deposit) |
| token_symbol, amount, amount_raw, price_usd, value_usd | | detail BUSINESS §3.3 |
| threshold_usd | double | snapshot ngưỡng lúc tính (audit sweep) |
| severity | string | `HIGH` / `CRITICAL` — AD8(2): CRITICAL = `value_usd ≥ absolute_critical_usd (5,000,000) ∨ z_score ≥ 3` |
| z_score | double nullable | từ `g_baseline` (§1B.2); null khi entity chưa đủ lịch sử ⇒ severity chỉ theo băng tuyệt đối |
| detection_rule | string | `static_threshold` / `adaptive_zscore` — rule nào quyết định severity |
| signal_state | string | `final` / `retracted` (§2.3) |
| retract_reason | string nullable | *(T3.3c)* `source_missing` / `label_changed` / `same_entity` / `not_cex_destination` / `price_revised` / `below_threshold` — null khi `final` (§2.3) |
| from_label_version, to_label_version | long | *(chưa code — T3.3c)* version SCD2 của nhãn hai phía **tại `block_time`**. T2.4 hiện có một cột `label_version` (chỉ phía from) |
| source_silver_version | long | *(chưa code — T3.3c)* version Delta của silver dùng để tính |

Message hiển thị ("Cảnh báo áp lực bán tháo…") render ở serving, không lưu.

### 1A.2. `g_netflow` — Bài toán 2, tổng USD (AD8(1): tách bảng, không có row `'ALL'`)

Grain: `(entity_key, window_start_ts)`. Cửa sổ trượt Δt=10p, bước 1p
(`config/gold.yaml`): mỗi phút 1 row/entity, `window = [start, start+600s)`.

| cột | ghi chú |
|---|---|
| entity_key, entity_type | từ `g_label_registry` tại `block_time` |
| window_start_ts, window_minutes | long PK, int (10) |
| inflow_usd, outflow_usd, netflow_usd | `netflow = inflow − outflow` (exact, GE check) |
| tx_in_count, tx_out_count | đếm transfer |
| signal_state, retract_reason | như `g_alerts`; cửa sổ bị rút khi đối soát không còn giao dịch nào thuộc entity ⇒ `no_transactions` |
| source_silver_version | như `g_alerts` *(chưa code)* |

Event nội bộ (from và to cùng entity_key) góp **cả hai chiều** → tự triệt tiêu
đúng BUSINESS §4.3. Không partition (chốt 2026-10-14 — chưa cần ở quy mô hiện tại; xem lại khi có số đo T3.3d).

### 1A.3. `g_netflow_by_token` — AD8(1): bảng riêng per-token

Grain `(entity_key, token_symbol, window_start_ts)` — cùng công thức, thêm chiều
token (ETH/USDT/USDC/WBTC). KHÔNG có rollup `'ALL'`; tổng = đọc `g_netflow`.
GE check chéo 2 bảng: `Σ by_token(netflow_usd) == g_netflow.netflow_usd` theo
(entity, window). Cột trạng thái/lineage như `g_netflow`.

### 1A.4. Alert bị loại — KHÔNG có bảng (AD8(3))

Metric `alerts_suppressed_total{reason=...}` + log, lý do trên candidate
"FUND_MM && value ≥ threshold": `same_entity` (đích cùng entity_key — kịch bản ②),
`not_cex_destination` (đích không phải CEX). Cả stream (T3.1) lẫn batch phát metric này.
Silver giữ đủ dữ liệu để tái lập. Khác với `retracted`: alert bị loại là **chưa từng**
thành alert; `retracted` là alert đã phát (`provisional` hoặc `final` trước đó) rồi bị rút.

## 1B. Bảng tham chiếu — "hợp đồng" giữa batch và stream (AD10)

Ghi bởi batch, đọc bởi **driver** của Spark Streaming lúc khởi động và khi làm mới
(quá 10–15 phút **hoặc** version Delta đổi), broadcast xuống executor. Ràng buộc:

- **Nhỏ** (< 10 MB) để broadcast; stream chỉ đọc bản ghi `is_current = true`.
- **Ghi nguyên khối** theo version Delta — stream không bao giờ đọc bảng đang ghi dở.
- **Cấm stream-static join** với các bảng này (Delta đọc lại bảng tĩnh mỗi micro-batch).
- Batch chết → stream dùng bản gần nhất; độ trễ nhãn 10–15 phút được đối soát (§2.3) sửa lại.

### 1B.0. `prices_daily` — giá ngày, silver join để tính `value_usd` *(T3.0g — đã code 2026-10-16: `batch/prices/job.py`)*

Bảng tham chiếu (token whitelist × ngày UTC): `token_symbol, date, price_usd`. Nguồn: giá đóng cửa nến 1d Binance
(`ingest/prices.py`, có cache JSON); mỗi ô là `PriceTable.price` của ngày đó — đã forward-fill, stablecoin thiếu ngày =
1.0. Token không có giá nào thì không có dòng ⇒ silver quarantine `missing_price`. Ghi đè nguyên khối (delta-rs) và
**chỉ ghi khi nội dung đổi**; job silver đọc một lần khi khởi động. Sửa giá ⇒ chạy lại job giá rồi dựng lại silver.
T4.6 sau này thêm giá theo phút/giờ cạnh bảng này (`g_prices`).

### 1B.1. `g_label_registry` — SCD2 theo event-time *(T3.3a — đã code 2026-10-15: `batch/registry/`)*

Thay nguồn hiện tại (`config/seed_addresses.yaml`, 50 ví, `label_version = 1` cố định).
Nguồn đích: toàn bộ ví đã gán nhãn trong eth-labels (tái dùng logic
`simulator/scripts/build_seed_addresses.py`) + **deposit address do batch suy ra** + nhãn tay.

> **Giai đoạn tới phase K8s (chốt 2026-10-15):** nhãn gốc chỉ lấy từ **seed list**
> (`config/seed_addresses.yaml`, `label_source = seed` — đứng chỗ `eth-labels`) + **nhãn tay**
> (`config/manual_labels.yaml`, ưu tiên cao nhất; thiếu nhãn thì bổ sung ở đây — nguồn sẵn có: seed v1
> 170 ví ở commit `e8b67f1`). Thay bằng eth-labels sau. Bảng lưu tại `<gold-uri>/label_registry`, do
> `batch.gold.job` làm mới trước khi tính gold (hoặc chạy riêng `python -m smbatch.registry.job`).

| cột | ghi chú |
|---|---|
| address | lowercase 0x…40; **duy nhất trong các bản ghi `is_current`** |
| entity_key, entity_name, entity_type | `entity_type ∈ {FUND_MM, CEX, OTHER}`; `entity_key = normalize(entity_name)` (cắt đuôi số `"Binance 14"`→`"Binance"`). Deposit address mang `entity_key` của sàn mà nó chuyển tiếp tới |
| label_source | `eth-labels` (hiện tạm là `seed`) / `deposit_heuristic` / `manual` |
| confidence | 0–1; `eth-labels`/`seed`/`manual` = 1.0; `deposit_heuristic` = min(1, số lần chuyển tiếp / 2N) |
| source_label, source_tag | nguyên gốc eth-labels (null với deposit_heuristic) |
| label_version | long, tăng mỗi khi nhãn của address đổi |
| valid_from_ts, valid_to_ts | **event-time** (`block_time`, unix s): nhãn có hiệu lực cho giao dịch có `block_time ∈ [valid_from_ts, valid_to_ts)`; `valid_to_ts` null = đang hiệu lực |
| is_current | `valid_to_ts IS NULL` |

- **Heuristic deposit address** (tham số trong `config/gold.yaml` → `registry`; **tạm chọn N = 3,
  T = 24h** ngày 2026-10-15 để luồng chạy được, hiệu chỉnh khi có eth-labels + sample tay): address
  không có nhãn gốc, đã nhận tiền từ bên ngoài, rồi chuyển tiếp vào hot wallet (nhãn gốc `CEX`) của
  **một** sàn ≥ N lần trong T giờ ⇒ nhãn `CEX`, `entity_key` = sàn đó, `entity_name` = `"<sàn> deposit"`,
  `valid_from_ts` = `block_time` của lần chuyển tiếp thứ N trong cửa sổ đầu tiên đạt ngưỡng. Đạt ngưỡng
  ở hơn một sàn ⇒ bỏ (không rõ sàn). Không dùng deposit đã suy ra làm hot wallet (tránh lan chuỗi).
- **Gộp SCD2 mỗi lượt:** nhãn đổi (`entity_key/name/type`, `label_source`) ⇒ đóng bản cũ + version mới
  từ cùng mốc (deposit: thời điểm đạt ngưỡng; seed/tay: `block_time` lớn nhất của silver + 1); đổi
  `confidence`/`source_*` ⇒ sửa tại chỗ; address biến mất khỏi nguồn ⇒ đóng bản hiện hành. Bảng ghi
  nguyên khối và **chỉ ghi khi nội dung đổi**.
- **Tra nhãn**: stream dùng bản `is_current`; batch đối soát dùng **as-of join** theo `block_time`
  — giao dịch được gán nhãn có hiệu lực **tại thời điểm xảy ra**.

### 1B.2. `g_baseline` — ngưỡng động z-score *(T3.3b — đã code 2026-10-16: `batch/baseline/`, `rules/baseline.py`)*

| cột | ghi chú |
|---|---|
| entity_key, hour_of_day | PK; entity = phía FUND_MM gửi; giờ UTC 0–23 |
| median_usd, mad_usd | median / MAD của **tổng USD FUND_MM → CEX trong một giờ**, tính trên các ngày có dữ liệu ở giờ đó |
| sample_days | số ngày có dữ liệu — dưới `baseline.min_sample_days` (mặc định 7) ⇒ không phát z-score (null) |
| window_days, computed_through_ts | cửa sổ tính (`baseline.window_days`, mặc định 60) + `block_time` lớn nhất của silver (event-time, không dùng đồng hồ máy) |

`z = (value_usd − median_usd) / (1.4826 · mad_usd)`; điền vào `g_alerts.z_score` (batch) và
alert `provisional` (stream — cùng hàm `rules.baseline.apply_z_score`). `z_score` null khi không có
baseline cho (entity, giờ), khi `sample_days` thiếu, hoặc khi `mad_usd = 0` (không đo được phân tán).

Quyết định thiết kế (2026-10-16):
- **Dân số = transfer FUND_MM → CEX khác entity** (đúng tập mà rule alert xét, mọi cỡ giá trị), gộp **tổng theo
  từng (ngày, giờ)** rồi lấy median/MAD qua các ngày. So một giao dịch với *tổng giờ* điển hình là phép so thận trọng
  (giá trị một giao dịch ≤ tổng giờ của nó), tránh để vô số giao dịch nhỏ kéo median xuống làm mọi alert ≥ $1M có z khổng lồ.
- **Median/MAD chính xác** (`percentile`), không xấp xỉ; ghi nguyên khối và chỉ ghi khi nội dung đổi.
- **Z chỉ nâng severity** (AD8-2: `CRITICAL = value ≥ $5M ∨ z ≥ 3`) — không hạ alert nào xuống; alert không đủ lịch sử giữ băng tuyệt đối.
- **Giới hạn đã biết:** baseline *hiện hành* áp cho mọi alert của lần chạy (chưa as-of theo thời điểm alert; ô ngày-giờ của
  chính alert nằm trong dân số). Chạy lại sau khi có thêm dữ liệu có thể đổi `z_score`/severity của alert cũ — thuộc phạm vi
  đối soát as-of T3.3c.

## 1C. Phân tích — bài toán 3 *(chưa code — Phase 4, làm sau khi bài 1 + 2 xong)*

| bảng | grain | nội dung | task |
|---|---|---|---|
| `g_prices` | (token, ts_minute) | chuỗi giá theo phút/giờ — **tách khỏi** giá daily ở khâu thu thập (giá daily chỉ dùng tính `value_usd`); không điền giá tương lai | T4.6 |
| `g_alpha` | (alert_id, horizon) | lợi suất sau alert `final` ở các horizon (1h/4h/24h), cờ hit, so với baseline thời điểm ngẫu nhiên | T4.7 |
| `g_threshold_sweep` | (threshold, mode) | hit-rate + số alert theo ngưỡng tĩnh vs z-score → đo Success Metric #5 | T4.7 |

Đầu ra: hit-rate tổng hợp vào Postgres (dashboard "độ tin cậy tín hiệu") + báo cáo CSV/markdown
→ team duyệt → `config/gold.yaml` → stream nạp lại ngưỡng.

`g_entity_holdings` (WS6, exposure %) — **chưa có trong kế hoạch**, nằm trong thứ tự cắt (architecture §9.2).

## 2. Batch job ghi gold

### 2.1. Thứ tự chạy mỗi chu kỳ

```
prices_daily ─► silver ─► (1) label_registry (T3.3a) ─► (2) baseline (T3.3b) ─► (3) đối soát alerts/netflow (T3.3c)
                                                                         │
g_prices (T4.6) ─────────────────────────────────────────────────────────┴─► (4) alpha (T4.7, sau)
```

(3) phụ thuộc (1) để tra nhãn as-of và (2) để điền `z_score`.

### 2.2. Transform (T2.4 — code dùng chung với stream)

```
silver Delta ──join g_label_registry (broadcast, 2 phía)──► enriched
   ├─► rule alert + severity băng  ──► g_alerts          (MERGE alert_id)
   └─► explode window grid (≤10 window/event) ──group──► g_netflow
                                                   └───► g_netflow_by_token
```

- **Một logic, hai luồng:** `rules/transform.py` (rule alert, severity, `enrich`) được stream T3.1
  tái dùng ⇒ `provisional` và `final` tính bằng cùng code; khác biệt chỉ đến từ dữ liệu (websocket
  chưa chốt vs dữ liệu đã chốt, trễ, nhãn đổi, giá sửa) — nền tảng để reliability % có nghĩa.
- **Window grid**: event tại τ góp vào mọi `start` trên lưới 60s với
  `start ∈ (τ−600s, τ]` ⇒ đúng 10 window/event (test: `test_netflow_event_joins_exactly_the_windows_that_contain_it`).
- **Severity**: `z_score` từ `g_baseline` (§1B.2); null (chưa đủ lịch sử / MAD = 0) ⇒ chỉ băng tuyệt đối.

### 2.3. Đối soát và rút lại (T3.3c — đã code 2026-10-22)

Chu kỳ: silver → gold job → publish → reconcile. Code: `batch/gold/retract.py` (Spark, trong gold
job), `serve/store.py` (quy tắc ghi Postgres), `batch/gold/reconcile.py` (Postgres, không cần JVM).

- **Ghi:** Delta MERGE upsert theo khóa (`alert_id`; `(entity_key, window_start_ts)`;
  `(entity_key, token_symbol, window_start_ts)`). Batch là **writer duy nhất** của gold ⇒
  `whenMatchedUpdateAll` an toàn. Bảng gold tạo trước T3.3c được thêm cột `retract_reason` tự động
  (append 0 dòng `mergeSchema`).
- **Rút lại bằng trạng thái, không xóa:** batch so kết quả mới với gold hiện có — row `final` có ở lần
  trước nhưng không còn trong kết quả mới ⇒ giữ giá trị cũ, `signal_state = 'retracted'` +
  `retract_reason`; row giữ lại để đếm được (reliability %, audit). Row `retracted` xuất hiện lại ở lần
  sau ⇒ về `final` (lý do null). Row đã `retracted` mà vẫn vắng: không đụng (giữ lý do lần đầu).
  - Lý do alert — xét giao dịch trong dữ liệu mới (enrich as-of) theo thứ tự rule:
    `source_missing` (không còn trong silver) → `label_changed` (phía gửi không còn FUND_MM) →
    `same_entity` → `not_cex_destination` → `price_revised` (dưới ngưỡng vì giá đổi) →
    `below_threshold` (giá không đổi — ngưỡng trong config đổi).
  - Lý do cửa sổ netflow: `no_transactions`.
- **Đẩy sang Postgres:** publish MERGE `final` / `retracted` vào kho phục vụ. **Cấm hạ cấp:**
  `provisional` chỉ ghi đè `provisional`; `final` ⇄ `retracted` ghi đè nhau tự do (đối soát lại).
  `alerts.provisional_severity` (chỉ ở Postgres) giữ severity của bản `provisional` cuối cùng khi batch
  ghi đè — null ⇔ luồng Real-time chưa từng phát alert đó.
- **Provisional mồ côi** (reconcile): còn `provisional` dù dữ liệu đã chốt tới `through_ts` (`block_time`
  lớn nhất của silver) ⇒ batch không ra kết quả đó ⇒ `retracted`. Alert: `source_missing` nếu giao dịch
  không có trong silver (websocket thấy bản chưa chốt), ngược lại `rule_not_met` (lý do chỉ có ở Postgres —
  không phân biệt được nhãn/giá/ngưỡng khi không tính lại rule). Cửa sổ netflow đã đóng
  (`start + W ≤ through_ts`) ⇒ `no_transactions`. Chưa chốt tới ⇒ giữ `provisional` tới lượt sau. Gold
  tính sau đó có bản `final` ⇒ publish đưa về `final` (tự sửa khi silver tiến giữa gold và reconcile).
- **Reliability %** = alert `provisional` thành `final` **cùng severity** / alert `provisional` đã đối
  soát (`final` + `retracted`; chưa chốt không tính) — Success Metric #4 (≥ 95%). Báo kèm **recall của
  luồng Real-time** = alert `final` có bản `provisional` / alert `final` có `block_time` từ alert
  `provisional` đầu tiên (trước đó luồng Real-time chưa chạy) — đo phần luồng Real-time bỏ lỡ (websocket
  rớt, nhãn trễ); alert `final` không có `provisional` vẫn được đẩy sang Postgres. Mỗi lượt ghi một dòng
  `reconcile_runs` (số đếm + hai tỉ lệ; null khi mẫu số = 0).
- **Giới hạn:** `provisional` tới sau khi batch đã chốt dòng đó bị chặn ghi nên không được ghi nhận là đã
  có bản `provisional` (recall thấp hơn thực tế một chút); reliability chỉ cho alert (netflow chỉ đối
  soát trạng thái). Bản `provisional` hiện là dữ liệu giả lập trong test — luồng Real-time làm ở nhánh khác.

## 3. GE validation suite (`batch/gold/validation.py`, chạy trong CI)

Ephemeral data context, pandas path (đọc gold bằng delta-rs → to_pandas;
scale skeleton là đủ, giữ pipeline không cần JVM khi validate):

- `g_alerts`: key non-null + unique; `from_entity_type='FUND_MM'`;
  `to_entity_type='CEX'`; `value_usd ≥ threshold_usd`; `from_entity_key ≠ to_entity_key`;
  `severity ∈ {HIGH, CRITICAL}`; `signal_state ∈ {final, retracted}`; `retract_reason` non-null ⇔
  `retracted`, giá trị trong enum §2.3 (T3.3c — cũng áp cho hai bảng netflow).
- `g_netflow`: key non-null + unique; `netflow_usd == inflow_usd − outflow_usd`
  (cột phái sinh `netflow_delta` rồi ExpectColumnPairValuesToBeEqual);
  `window_minutes = 10`.
- `g_netflow_by_token`: như trên + `token_symbol` trong whitelist.
- `g_label_registry` *(T3.3a)*: `address` unique trong `is_current`; khoảng
  `[valid_from_ts, valid_to_ts)` của cùng address không chồng nhau; `entity_type` ∈ enum;
  `label_source` ∈ enum; `confidence ∈ [0, 1]`.
- `g_baseline` *(T3.3b — `baseline_suite`)*: `mad_usd ≥ 0`, `median_usd ≥ 0`, `sample_days ≥ 1`; `hour_of_day ∈ [0, 23]`; PK unique.
- AC T2.4 "GE bắt được fixture lỗi": suite trả `success=False` khi bơm row phá
  rule (severity lạ, value dưới ngưỡng, netflow lệch) — `tests/test_gold_validation.py`.

## 4. Ground truth synthetic

Nguồn sự thật: `config/expected_outputs.json` (T1.5). Test đọc trực tiếp file JSON này
(không import module simulator — CI platform không cài simulator).

> **Đổi ở T3.0 (đã làm 2026-10-15):** (a) `block_time` synthetic neo vào block thật cuối cùng trước kịch bản
> (`time_anchor`, +12s/block) — năm 2026, đơn điệu với dữ liệu thật (trước đây `block_number × 12` → 1979);
> (b) **một nguồn đáp án duy nhất** `config/expected_outputs.json` + `config/synthetic_stream.jsonl` (v2: ghi
> thêm `start_block` + `time_anchor` để sinh lại byte-identical; đã xóa `tests/fixtures/synthetic_v1`);
> (c) kỳ vọng ③ đổi như dưới — **đã làm 2026-10-15** (T3.0f lịch sử ví trung gian + T3.3a nhãn deposit).

- ① dump_direct $5M USDT Jump→Binance ⇒ `g_alerts` có row, `CRITICAL`, `final`.
- ② internal_transfer Jump→Jump $5M ⇒ KHÔNG alert; metric suppressed `same_entity` +1.
- ③ dump_via_intermediary FUND_MM→X→CEX (T3.0f + T3.3a): X là ví **không nhãn**, có 4 lần nhận
  $100k rồi chuyển tiếp ngay vào hot wallet Binance (trong ~2 phút) ⇒ registry v2 gán X = `CEX`,
  `entity_key = Binance`, `entity_name = "Binance deposit"` từ lần chuyển tiếp thứ 3 ⇒ **leg1 FUND_MM→X
  $5M = ALERT CRITICAL**; leg2 X→hot wallet Binance không alert (phía gửi không phải FUND_MM). Lịch sử
  deposit (tag `DEPOSIT_HISTORY`) không alert. `suppressed_not_cex_destination` = 0.
- ④ mixed_flow: `netflow_windows` trong JSON (W1 +1.5M, W2 −1.2M) phải khớp
  cửa sổ lưới `g_netflow` tại `window_start` tương ứng; cộng thêm alert HIGH
  từ $1.5M FUND_MM→CEX.

## 5. Bố cục lưu trữ

`s3://lakehouse/lake/batch/gold/` (MinIO, Delta): `alerts` (partition `date`) · `netflow` · `netflow_by_token` ·
`label_registry` · `prices_daily` · `baseline` · *(sau)* `prices` · `alpha` · `threshold_sweep`. Đường dẫn
`label_registry`/`baseline`/`prices`/`alpha` chốt khi code T3.3a/T3.3b/T4.6/T4.7.

## 6. Quyết định

**AD8 — chốt 2026-10-13:**

1. Netflow **tách 2 bảng** (`g_netflow` tổng USD, `g_netflow_by_token`
   per-token) — không dùng row `'ALL'`; consumer chọn bảng, không lọc cột.
2. Severity hybrid: `CRITICAL = (value_usd ≥ 5,000,000) ∨ (z_score ≥ 3)`;
   `HIGH` = còn lại; mọi ngưỡng trong `config/gold.yaml`.
3. Suppressed chỉ log metric — không bảng; silver là audit trail.

**Cập nhật 2026-10-14 (AD9/AD10, `plan.md`):**

4. Gold chỉ do batch ghi; stream không ghi gold, chỉ đọc nhóm bảng tham chiếu (§1B).
5. Trạng thái trong gold: `final` | `retracted`; **rút lại bằng đổi trạng thái, không xóa row** (§2.3).
6. Lineage `source_silver_version` trên các bảng kết quả (không dùng wall-clock).
7. `g_label_registry` là **SCD2 theo event-time** (`block_time`); batch tra nhãn as-of, stream dùng `is_current`.
8. `g_netflow` **chưa partition** — xem lại khi có số đo T3.3d.
9. Kỳ vọng kịch bản ③ đổi thành ALERT ở leg1 khi ví trung gian được gán nhãn deposit — đã làm (T3.0f + T3.3a, 2026-10-15).
