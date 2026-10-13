# Gold Modeling — silver → gold (AD8, chốt 2026-10-13)

> Thiết kế layer gold theo `plan.md` T2.4/T3.1–T3.3, `BUSINESS.md` §3–§4/§7,
> `architecture.md` §3/§9.2. Ba quyết định AD8 ở cuối file. Code:
> `platform/src/smplatform/gold/` (T2.4 — batch transform + GE suite).

## 1. Bảng

### 1.1. `g_label_registry` — dimension enrich (không phải đầu ra, bảng DIM)

Nguồn `config/seed_addresses.yaml` (50 ví, seed v2). `entity_name` trong YAML
đã chuẩn hóa ("Binance" chứ không "Binance 14" — tag gốc giữ ở `source_tag`).

| cột | ghi chú |
|---|---|
| address | PK, lowercase 0x…40 |
| entity_name, entity_type | `entity_type ∈ {FUND_MM, CEX, OTHER}` |
| entity_key | = `normalize(entity_name)`: cắt đuôi số (`"Binance 14"`→`"Binance"`) — phòng khi nguồn sau này có hậu tố |
| source_label, source_tag | nguyên gốc eth-labels |
| label_version | int, mặc định 1 — version hóa khi registry đổi |

Broadcast join vào from và to của silver (bảng nhỏ, join const).

### 1.2. `g_alerts` — Bài toán 1, event-level (stream T3.1 ghi provisional; batch T2.4 recompute `final`)

Grain: 1 row = 1 transfer khớp rule. Rule (BUSINESS §3.2):
`from_entity_type = FUND_MM ∧ to_entity_type = CEX ∧ value_usd ≥ threshold_usd`
∧ `from_entity_key ≠ to_entity_key` (loại nội bộ).

| cột | kiểu | ghi chú |
|---|---|---|
| alert_id | string | MERGE key = `dedup_key` silver → idempotent |
| tx_hash, log_index | string, long | trace về silver/bronze |
| block_time, date | long, string | event-time; partition `date` |
| from_address, from_entity_key, from_entity_name | string | phía FUND_MM |
| to_address, to_entity_key, to_entity_name | string | phía CEX |
| token_symbol, amount, amount_raw, price_usd, value_usd | | detail BUSINESS §3.3 |
| threshold_usd | double | snapshot ngưỡng lúc cháy (audit sweep) |
| severity | string | `HIGH` / `CRITICAL` — băng AD8(2): CRITICAL = `value_usd ≥ absolute_critical_usd (5,000,000) ∨ z_score ≥ 3` |
| z_score | double nullable | baseline adaptive (WS4) — null khi chưa có baseline ⇒ severity chỉ theo băng tuyệt đối |
| detection_rule | string | `static_threshold` / `adaptive_zscore` — rule nào quyết định severity |
| signal_state | string | `provisional` (stream) / `final` (batch recompute) |
| label_version | int | bản registry dùng lúc enrich |

Không lưu cột wall-clock ⇒ row deterministic (AC T3.2). Message hiển thị
("Cảnh báo áp lực bán tháo…") render ở serving, không lưu.

### 1.3. `g_netflow` — Bài toán 2, tổng USD (AD8(1): tách bảng, không có row `'ALL'`)

Grain: `(entity_key, window_start_ts)`. Cửa sổ trượt Δt=10p, bước 1p
(`config/gold.yaml`): mỗi phút 1 row/entity, `window = [start, start+600s)`.

| cột | ghi chú |
|---|---|
| entity_key, entity_type | từ registry |
| window_start_ts, window_minutes | long PK, int (10) |
| inflow_usd, outflow_usd, netflow_usd | `netflow = inflow − outflow` (exact, GE check) |
| tx_in_count, tx_out_count | đếm transfer |
| signal_state | provisional / final như g_alerts |

Event nội bộ (from và to cùng entity_key) góp **cả hai chiều** → tự triệt tiêu
đúng BUSINESS §4.3. Không cột wall-clock.

### 1.4. `g_netflow_by_token` — AD8(1): bảng riêng per-token

Grain `(entity_key, token_symbol, window_start_ts)` — cùng công thức, thêm chiều
token (ETH/USDT/USDC/WBTC). KHÔNG có rollup `'ALL'`; tổng = đọc `g_netflow`.
GE check chéo 2 bảng: `Σ by_token(netflow_usd) == g_netflow.netflow_usd` theo
(entity, window).

### 1.5. Bảng batch cuối ngày (T3.3 — chưa code ở T2.4)

| bảng | grain | nội dung |
|---|---|---|
| (reconcile) | — | batch recompute đè `signal_state='final'` (MERGE cùng key); % khớp provisional = reliability ≥95% (Success Metric #4) |
| `g_entity_holdings` | (entity, token, date) | snapshot phục vụ `exposure_pct` (WS6) |
| `g_alpha_report` | (alert_id, horizon) | hit-rate vs baseline, xuất CSV + markdown (T3.3) |
| `g_threshold_sweep` | (threshold, mode) | băng severity/adaptive vs static (T3.3) |

### 1.6. Alert bị loại — KHÔNG có bảng (AD8(3))

Metric `alerts_suppressed_total{reason=...}` + log, hai lý do trên candidate
"FUND_MM && value ≥ threshold": `same_entity` (đích cùng entity_key — kịch bản
②), `not_cex_destination` (đích OTHER — kịch bản ③ leg1). Silver giữ đủ dữ
liệu để tái lập bất cứ lúc nào.

## 2. Transform (T2.4, batch Spark — nền cho stream T3.1/T3.2)

```
silver Delta ──join g_label_registry (broadcast, 2 phía)──► enriched
   ├─► rule alert + severity băng  ──► g_alerts          (MERGE alert_id)
   └─► explode window grid (≤10 window/event) ──group──► g_netflow
                                                   └───► g_netflow_by_token
```

- **Window grid**: event tại τ góp vào mọi `start` trên lưới 60s với
  `start ∈ (τ−600s, τ]` ⇒ ≤10 window/event; đủ để tái lập mọi cửa sổ trượt.
- **Idempotent**: ghi bằng Delta MERGE cùng cơ chế silver (`merge_insert`).
- **Severity**: `z_score` null ở T2.4 (chưa có baseline) ⇒ chỉ băng tuyệt đối;
  cột sẵn sàng cho WS4.

## 3. GE validation suite (`gold/validation.py`, chạy trong CI)

Ephemeral data context, pandas path (đọc gold bằng delta-rs → to_pandas;
scale skeleton là đủ, giữ pipeline không cần JVM khi validate):

- `g_alerts`: key non-null + unique; `from_entity_type='FUND_MM'`;
  `to_entity_type='CEX'`; `value_usd ≥ threshold_usd`; `from_entity_key ≠ to_entity_key`;
  `severity ∈ {HIGH, CRITICAL}`; `signal_state ∈ {provisional, final}`.
- `g_netflow`: key non-null + unique; `netflow_usd == inflow_usd − outflow_usd`
  (cột phái sinh `netflow_delta` rồi ExpectColumnPairValuesToBeEqual);
  `window_minutes = 10`.
- `g_netflow_by_token`: như trên + `token_symbol` trong whitelist.
- AC T2.4 "GE bắt được fixture lỗi": suite trả `success=False` khi bơm row phá
  rule (severity lạ, value dưới ngưỡng, netflow lệch) —
  `tests/test_gold_validation.py`.

## 4. Ground truth synthetic (AC "gold có dữ liệu sau khi replay")

Nguồn sự thật: `config/expected_outputs.json` (T1.5) — 4 kịch bản. Test đọc
trực tiếp file JSON này (không import module simulator — tách module, CI platform
không cài simulator):

- ① dump_direct $5M USDT Jump→Binance ⇒ `g_alerts` có row, `CRITICAL`.
- ② internal_transfer Jump→Jump $5M ⇒ KHÔNG alert; metric suppressed
  `same_entity` +1.
- ③ dump_via_intermediary FUND_MM→OTHER→CEX: base rule không bắt chân nào
  (leg1 FUND_MM→OTHER, leg2 OTHER→CEX — tag ground truth `ALERT` cho leg2
  thuộc multi-hop WS5, P1) ⇒ assert không false-alert leg1; WS5 xử lý phần còn lại.
- ④ mixed_flow: `netflow_windows` trong JSON (W1 +1.5M, W2 −1.2M) phải khớp
  cửa sổ lưới `g_netflow` tại `window_start` tương ứng; cộng thêm alert HIGH
  từ $1.5M FUND_MM→CEX.

## 5. AD8 — ba quyết định chốt 2026-10-13

1. Netflow **tách 2 bảng** (`g_netflow` tổng USD, `g_netflow_by_token`
   per-token) — không dùng row `'ALL'`; consumer chọn bảng, không lọc cột.
2. Severity hybrid: `CRITICAL = (value_usd ≥ 5,000,000) ∨ (z_score ≥ 3)`;
   `HIGH` = còn lại; mọi ngưỡng trong `config/gold.yaml`.
3. Suppressed chỉ log metric — không bảng; silver là audit trail.
