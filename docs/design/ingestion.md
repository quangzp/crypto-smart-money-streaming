# Ingestion Design — Backfill + Poller (T2.1)

> Code: `simulator/src/simulator/backfill/` (Bài 1) · `platform/src/smplatform/ingest/` (Bài 2).
> Hợp đồng biên giới: `boundary-contract.md` v2.0. Cập nhật: 2026-10-10.
>
> **2026-10-14:** (1) contract **v3.0/v3.1** — poller REST sẽ được thay bằng **hai luồng thu thập độc lập** (`architecture.md` §10.5): **listener real-time** `WS /v3/stream` → gate → Kafka, không raw (T3.0d) và **batch ingest** `/v3/transfers` tới `head − N` (N mặc định 2) → gate → raw zone MinIO + bronze, không Kafka (T3.0b); tài liệu này mô tả bản v2 đang chạy. (2) **K8s dời về Phase 4** — tuần 4–6 poller chạy trên host với stack compose (`docs/design/local-run.md`); các mục nhắc pod/PVC/`kubectl` (D1, D3, §5, §6) áp dụng lại ở T4.0b, manifest tại commit `9dffb0f`.

## 1. Tổng quan đường dữ liệu

```
Etherscan V2 API ──(pace ≤5 req/s, tenacity, resume)──► SQLite canonical + raw zlib
                                                              │
                                              Mock Data API v1 (uvicorn :8000, host)
                                                              │ HTTP (poller, trong K8s)
                                                              ▼
        Poller: /v1/head → per-address /v1/transfers (cursor)
          ├─ raw zone (gzip JSON, PVC /data/raw)      — audit + reprocess
          ├─ quality gate: Transfer v1 + join giá daily Binance → value_usd
          │     ├─ hợp lệ ────────────► bronze (Delta/MinIO, partition date, append-only)
          │     │                      └► Kafka transfers.v1 (key=address, 12 partitions)
          │     ├─ contract creation ─► bronze, bỏ khỏi Kafka + log + metric (ngoài pipeline nghiệp vụ)
          │     └─ sai schema ────────► bỏ + log + metric lý do (không bronze/Kafka; gốc còn ở raw zone)
          └─ watermark per address (SQLite poll_progress) — advance SAU khi ghi
```

## 2. Backfill (Bài 1)

- **Etherscan V2** (`api.etherscan.io/v2/api`, `chainid=1`) — V1 đã deprecated toàn cục
  (2025); module/action/envelope giữ nguyên, chỉ thêm `chainid`.
- **Pacing**: TokenBucket 5 req/s mặc định (AC ≤5). **Retry**: tenacity, exponential
  1→30s, 6 lần, chỉ với lỗi transport/envelope.
- **Pagination**: `offset=1000` — V2 free tier **clamp 1000 records/trang** (page với
  offset lớn hơn bị cắt âm thầm → trước fix, 23 address bị thiếu dữ liệu nghiêm trọng).
  Trang đầy → page tiếp; trang không đầy → hết.
- **Resume**: watermark `backfill_progress(address, module) → last_done_block`; refetch
  **INCLUSIVE** từ watermark (trang có thể dừng giữa block dày — refetch bản ghi biên,
  PK `(tx_hash, log_index)` + `ON CONFLICT DO NOTHING` lo dedup). `INSERT OR IGNORE`
  KHÔNG dùng vì nuốt luôn CHECK constraint (whitelist token).
- **Raw audit**: mỗi response page nén zlib lưu `raw_etherscan` — sửa transform mà
  không scrape lại.
- **Seed mirror**: CLI mirror `config/seed_addresses.yaml` vào bảng `seed_addresses`
  (mock Data API validate address theo bảng này).

## 3. Poller (Bài 2) — `smplatform.ingest`

- **API client** (`api.py`): httpx + tenacity + **circuit breaker** (5 lỗi liên tiếp →
  mở, half-open sau 30s). `run_forever` bắt mọi exception per pass → log + retry
  (poller phải sống khi nguồn chết — risk "mock server chết giữa demo").
- **Watermark** (`state.py`): `poll_progress(address) → next_block`, chỉ tiến (MAX).
  Advance SAU khi produce/ghi bronze → **at-least-once**; consumer dedup theo
  `dedup_key` (tx_hash:log_index) ở tầng sink (AD2 foreachBatch idempotent).
- **Nguồn rewind** (mock `loop`/`seek` về đầu): watermark > head+1 → replay từ head
  mới (consumer dedup, không mất không trùng logic).
- **Quality gate** (`gate.py`): raw dict → Transfer v1 (`parse_transfer`, schema chặt).
  `amount = amount_raw / 10^decimals` (Decimal); `value_usd = amount × price_usd`.
  Contract creation (to_address null): hợp lệ schema → bronze (history đầy đủ),
  không vào topic chính (boundary §2.2 "tự quarantine"). Bản gate loại **không còn DLQ**
  (2026-10-15, theo quyết định architecture.md §3 ngày 2026-10-14): log 1 dòng + metric
  `sm_poller_gate_rejected_total{reason}` (label chỉ lấy loại lý do — `invalid` /
  `contract_creation`; chi tiết ở log).
- **Giá** (`prices.py`): Binance Spot API `GET /api/v3/klines` (`interval=1d`,
  public, không cần API key) — giá ngày = **close** của nến daily (nến 1d mở 00:00
  UTC, khớp ngày UTC của `block_time`). Map whitelist: ETH→`ETHUSDT`, WBTC→`BTCUSDT`
  (WBTC neo 1:1 BTC), USDC→`USDCUSDT`; USDT = $1 (quote USDT coi ≈ USD). Một request
  ≤1000 nến → 1 call/coin phủ đủ window. Cache JSON trên PVC — restart không refetch
  (tránh 429 rate limit theo IP; bỏ qua 429 lặp lại → Binance trả 418 ban IP). Fetch
  fail → dùng cache cũ, **không crash ingestion** (value_usd=0, recompute được từ
  amount_raw vì bronze immutable). Stablecoin USDT/USDC fallback $1; ETH/WBTC
  forward-fill ngày gần nhất; nến ngày hiện tại (chưa đóng) bị bỏ, không vào cache.
  Base đổi qua env `BINANCE_API_BASE`; `api.binance.com` trả 451 (chặn theo vùng) →
  tự chuyển sang mirror market data `data-api.binance.vision`. Retry backoff chỉ với
  lỗi transport/429/5xx — 418 không retry.
- **Bronze** (`bronze.py` từ T1.6): append-only Delta trên MinIO `s3://bronze/transfers`,
  partition `date` (UTC của block_time). Đọc lại bằng cả delta-rs lẫn Spark.
- **Kafka** (`sink.py`): `kafka-python` idempotent producer, `acks=all`,
  **key=address** (AD7). Không set `KAFKA_BOOTSTRAP` → LoggingSink (dry-run/CI).
- **Dedup trong pass**: cursor = block bản ghi cuối (contract §2.2) → trang sau refetch
  block biên; bộ nhớ `seen` per pass loại trùng.

## 4. Quyết định chốt tại T2.1

| # | Quyết định | Lý do |
|---|---|---|
| D1 | Pod→host qua `host.docker.internal:8000` | kind trên Docker Desktop: 172.18.0.1 là gateway của VM (không phải host Windows). `host.docker.internal` resolve được từ pod qua CoreDNS forward (verify 200 từ pod 2026-10-10). Cluster mới: `extraHosts` trong kind-config cho môi trường Linux. |
| D2 | Topic `transfers.v1` = 12 partitions | AD7 (trần parallelism). Topic cũ 3 partitions → `--alter --partitions 12` (đã chạy trên cluster, chỉ tăng được). |
| D3 | PVC `poller-data` (2Gi) cho /data | raw zone + watermark + price cache sống qua pod restart (emptyDir làm mất state + 429 Binance). |
| D4 | Poller at-least-once, dedup phía consumer | đơn giản, đúng chuẩn streaming; bronze append + Kafka idempotent consumer = effectively-once ở sink (T2.3). |
| D5 | Mock server lock sqlite connection | FastAPI threadpool dùng chung connection (`check_same_thread=False`) → query song song từng trả row null (đã bắt được qua DLQ!). Fix: `threading.Lock` quanh clock+fetch. |

## 5. Số liệu chạy thật (2026-10-10)

- Backfill: 170 seed address × 2 module, window 9 tuần (block 25,706,193 → head),
  **88,574 transfers**, raw 340+ pages (resume chạy 2 pass không trùng — verify bằng
  tổng count ổn định giữa 2 run), global span **63.2 ngày**.
- **AC "≥90% seed ví có ≥8 tuần dữ liệu": KHÔNG ĐẠT literal** — 51/170 ví (30%) có
  dữ liệu, 18/170 (11%) có span ≥56 ngày. Nguyên nhân: (a) nhiều quỹ/MM trong seed
  list không có giao dịch nào trong 9 tuần; (b) Etherscan free API không index đủ
  lịch sử ví hyper-active (VD Binance 7 `0xbe0eb53f…` chỉ trả 3 records/window).
  → Đúng Risk #2 trong plan.md; cần team quyết: mở rộng seed list theo ví đang hoạt
  động / hạ kỳ vọng xuống "dataset span ≥8 tuần" (đã đạt: 63.2 ngày).
- Poller in-cluster (Deployment `smart-money/poller`, image `smplatform:0.1.0`):
  pass ~1-3s/170 address, produce vào Kafka 12 partitions, bronze ghi được đọc lại
  qua delta-rs (3,384+ rows, top value_usd $34.1M USDC), DLQ bắt đúng 3 bản ghi lỗi
  schema kèm lý do (row null từ race trước fix + amount=0).

## 6. Chạy lại

```bash
# Bài 1 (host):
$env:ETHERSCAN_API_KEY=...  # hoặc .env
python -m simulator.backfill.cli --addresses config/seed_addresses.yaml --db simulator.db --start-block <9-tuần-trước>
uvicorn simulator.server.app:data_app --host 0.0.0.0 --port 8000

# Bài 2 (local, tuần 4–6): xem docs/design/local-run.md §3.3
# Bài 2 (cluster, Phase 4 — manifest khôi phục từ commit 9dffb0f):
docker build -f platform/Dockerfile -t smplatform:0.1.0 .
kind load docker-image smplatform:0.1.0 --name smart-money
kubectl apply -f infra/k8s/poller-data-pvc.yaml -f infra/k8s/poller-deployment.yaml
```

## 7. V2 top-up + seed list v2 (2026-10-13) — Risk #2 resolution

### 7.1. Root cause của gap "51/170 ví" (2026-10-10)

1. **Page-pagination dính trần 10k records free tier**: ví có lịch sử >10k
   records/module (Binance 14, các ví hyper-active) trả status-0 "Max results…
   upgrade PRO" từ trang 11 — code cũ coi **mọi status-0 là hết dữ liệu** → đánh dấu
   done, nuốt mất toàn bộ phần sau. Binance 14 = 0 records dù là ví CEX tích cực
   nhất của dataset.
2. **V2 `tokentx` không trả `logIndex`** → `log_index=0` cho mọi entry ERC-20 →
   nhiều entry cùng tx đụng PK `(tx_hash, log_index)`, `ON CONFLICT DO NOTHING`
   giữ lại đúng 1 bản ghi (swap 2-3 chân bị mất chân).

### 7.2. Fix — hai script mới

- **`simulator/scripts/walk_window.py`** — block-range walker: quét theo khung block
  thích ứng trong `[start_block, end_block]` (khung trả ~10k records → chia đôi; vùng
  thưa → phóng to ×2) — trần 10k là trần **per query**, không phải per ví, nên không
  bao giờ dính. ERC-20: `log_index = 1e9 + crc32(contract|from|to|value) % 1e9`
  (nhận diện ổn định khi refetch, không phụ thuộc thứ tự trả về). Resume watermark
  `backfill_progress` per (address, module), refetch biên INCLUSIVE + dedup PK.
  Rate-limit status-0 ("Max calls per sec — key này giới hạn **3/s**, không phải 5)
  được retry backoff, không còn bị nuốt.
- **`simulator/scripts/census_seed.py`** — census per-ví trên `simulator.db`
  (volume/span in-window) → chốt seed list v2 theo top volume + quota
  `≥10 FUND_MM / ≥15 CEX` + pin ví canonical (Binance 14 — ví ví dụ CEX của
  BUSINESS.md, v1 curate theo RULES không bao giờ chọn nó). `--apply-db` đồng bộ
  bảng `seed_addresses` (whitelist 422 của Data API).

### 7.3. Kết quả final (sau 2 pass walker, ~2.5 phút)

> **Cập nhật 2026-10-13 (sáng sau):** Walker đã fix hoàn chỉnh (offset clamp 1000 +
> halve + paginate dense segment) đang chạy top-up nền — B14 txlist/tokentx vùng
> dense thực tế ~2.6 records/block, khối lượng window lớn hơn nhiều lần so với bảng
> dưới. Số liệu bảng = mốc verify AC (top-up đầu); census lại bằng
> `census_seed.py` sau khi walker chạy xong để có số cuối.

| Chỉ số | 2026-10-10 (cũ) | 2026-10-13 (v2) |
|---|---|---|
| AC | ≥90% × 170 ví ≥8 tuần — **11%** | **≥50 ví có data — 50/50 (100%)** |
| Seed list | 170 (curate RULES) | **50** (CEX 20 · FUND_MM 29 · OTHER 1 + pin Binance 14) |
| Transfers | 88,574 | **119,473** tại mốc verify; top-up nền đang nâng lên (đã vượt 780k, xem census cuối) |
| Window | 25,706,193 → head (63.2 ngày) | 25,706,193 → 26,182,249 (~66 ngày) |
| Ví span ≥56d | 18/170 | **25/50** |
| Binance 14 | 0 records | **4,030 (span 66.2d)** tại mốc verify — walker đang Backfill đủ vùng dense (~trăm nghìn records) |

### 7.4. AC T2.1 (định nghĩa mới, 2026-10-13)

> **"≥50 ví có data transfer trong window (block 25,706,193 → head)"** — đạt 50/50.

AC cũ "≥90% của 170 ví có ≥8 tuần" bị bãi bỏ: 170 ví v1 có ~70% không hoạt động
trong window (census: chỉ 54/170 có data), nên % trên list chết là metric vô nghĩa.
Đổi lại, seed list v2 chỉ giữ ví **đang hoạt động**. Ví span ngắn (<56d) vẫn giữ vì
volume in-window cao (VD Kraken 15,184 transfers). Quirk đã biết: Alameda
`0x0c0fe4…` có 2 transfer với block_time vô lý (span tính ra 17,045 ngày) — dữ liệu
lịch sử cũ, 2 row, không ảnh hưởng window chính.

### 7.5. Chạy lại

```bash
$env:PYTHONPATH='simulator/src'
python simulator/scripts/walk_window.py --db simulator.db --seed config/seed_addresses.yaml   # resume tự vá
python simulator/scripts/census_seed.py --db simulator.db --out config/seed_addresses.yaml --report census_report.csv --apply-db
$env:PYTHONIOENCODING='utf-8'; python -m simulator.seeding.cli --db simulator.db --seed 42 --out config/expected_outputs.json  # re-seed synthetic sau khi đổi seed list (xoá scenario cũ trước nếu đổi role)
```
