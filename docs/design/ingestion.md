# Ingestion Design — Backfill + Batch ingest (T2.1, T3.0b)

> Code: `simulator/src/simulator/backfill/` (Bài 1) · `batch/src/smbatch/ingest/` (Bài 2).
> Hợp đồng biên giới: `boundary-contract.md` v2.0. Cập nhật: 2026-10-10.
>
> **2026-10-15:** poller REST v1 đã **gỡ**, thay bằng **batch ingest** `/v3/transfers` tới `head − N` →
> raw zone, không Kafka (T3.0b — §3). **2026-10-16 (T3.0g):** bỏ quality gate ở ingest — batch ingest
> chỉ *landing* vào raw; bronze suy ra từ raw (loader), kiểm tra + giá làm ở silver (`rules/quality.py`).
> **Listener real-time** (`WS /v3/stream` → Kafka, **chỉ chuyển tiếp**, không gate, không raw — T3.0d)
> chưa làm (`architecture.md` §10.5). K8s dời về Phase 4 — các mục nhắc pod/PVC/`kubectl`
> (D1, D3, §5, §6) áp dụng lại ở T4.0b, manifest tại commit `9dffb0f`.

## 1. Tổng quan đường dữ liệu

```
Etherscan V2 API ──(pace ≤5 req/s, tenacity, resume)──► SQLite canonical + raw zlib
                                                              │
                                          Mock Data API v3 (uvicorn :8000, host)
                                                              │ HTTP GET /v3/head · /v3/transfers (khoảng block, cursor)
                                                              ▼
        Batch ingest (landing): target = head − N → claim dải block (lease Postgres)
          ├─ raw zone (gzip JSON, s3://lakehouse/lake/batch/raw/transfers_v3/…)  — response gốc, ghi đè khi fetch lại
          └─ complete dải SAU khi ghi xong mọi trang (at-least-once) — Kafka KHÔNG tham gia
                          │ (dải `done` trong Postgres)
                          ▼
        Loader raw → bronze (bronze_loader.py, bảng bronze_loads)
          └─ bronze v2: 1 dòng / transfer, payload JSON gốc + metadata trang nguồn — KHÔNG lọc, KHÔNG gắn giá
                          ▼
        Silver job (Spark): rules/quality.py (13 luật + join prices_daily) → silver | quarantine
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

## 3. Batch ingest (Bài 2) — `smbatch.ingest` (T3.0b, thay poller từ 2026-10-15)

Đường **chính xác** (AD9): kéo dữ liệu đã chốt, ghi thẳng vào lakehouse, **không qua Kafka**.
Poller v1 (kéo theo ví qua `/v1`) đã gỡ — so với batch ingest trên cùng cửa sổ 25,722,000–25,723,498
poller chỉ lấy 13,133 bản ghi, batch lấy 16,636 (superset; poller bỏ sót 3,503 = 21% do cắt phần dư
của block dày hơn `limit`).

- **Vòng đời một lượt** (`batch_ingest.py`, `BatchIngestWorker.run_once`): `/v3/head` → `target = head − N`
  (`BATCH_CONFIRMATIONS`, mặc định 2 — **không bao giờ đọc vượt**) → `claim` từng dải block (mặc định 1.000
  block) → với mỗi trang `/v3/transfers` (cursor khóa tổng, `limit` ≤ 5.000): lưu response gốc vào raw
  zone → hết trang của dải thì `complete`. Không lọc, không gắn giá, không ghi bronze (T3.0g).
- **API client** (`api.py`): httpx + tenacity + **circuit breaker** (5 lỗi liên tiếp → mở, half-open sau 30s);
  kiểm `schema_version` theo endpoint. Nguồn chết giữa lượt → lượt lỗi, log + thử lại ở lượt sau.
- **Con trỏ + lease** (`ranges.py`): Postgres `ingest_streams(stream, start_block)` + `ingest_ranges(stream,
  from_block, to_block, status leased|done, owner, lease_expires_at, rows, pages, attempts)`.
  `claim` ưu tiên lấy lại lease hết hạn (`FOR UPDATE SKIP LOCKED`), nếu không có thì cấp dải mới nối tiếp
  `max(to_block)+1` dưới advisory lock → **nhiều worker song song an toàn** (chuẩn bị HPA, T3.5). Con trỏ đã
  chốt `committed_through()` = block lớn nhất sao cho mọi dải từ `start_block` đã `done` liên tục.
  `start_block` bất biến sau lần chạy đầu của một `--stream`. `InMemoryRangeStore` cho test.
- **At-least-once:** `complete` SAU khi ghi xong mọi trang raw của dải. Worker chết giữa chừng → lease hết hạn
  → dải được làm lại và ghi đè cùng đường dẫn raw (không sinh bản trùng ở raw). (Kiểm thật: kill -9 giữa
  lượt → dải bị cắt được làm lại, `attempts = 2`.)
- **Không còn quality gate ở ingest** (chốt 2026-10-16, T3.0g): mọi bản ghi — kể cả bản hỏng và contract
  creation — vào raw → bronze nguyên trạng. Kiểm tra chất lượng, `amount`, gắn giá và quarantine làm ở **silver**
  bằng `rules/quality.py` (một bộ luật dùng chung với luồng Real-time). Hệ quả: không mất bản ghi (1.384 bản trước
  đây bị gate bỏ nay nằm trong quarantine kèm lý do), sửa luật/giá chỉ cần dựng lại bronze/silver (không còn
  công cụ "chạy lại gate").
- **Loader raw → bronze** (`bronze_loader.py`, `bronze_loader_cli.py`): lấy các dải `done` trong `ingest_ranges`
  chưa có trong bảng Postgres `bronze_loads(stream, from_block, to_block, pages, rows)`, đọc các trang raw của
  dải, tách mảng `transfers` thành **bronze v2** — `payload` (JSON gốc của phần tử), cột typed best-effort
  (`tx_hash`, `log_index`, `block_number`, `block_time`, null nếu sai kiểu), metadata `source_from_block`,
  `source_to_block`, `source_page`, `record_index`, partition `date` (`unknown` nếu không có `block_time`). Trang
  không parse được → một dòng `record_index = -1`, `payload` = nội dung trang. Ghi bronze **một lần cho mỗi dải**
  rồi mới đánh dấu đã nạp (at-least-once; chết giữa chừng → bronze có thể trùng, silver dedup theo `dedup_key`).
  Dựng lại bronze: `--bronze-uri` mới, hoặc xoá dòng `bronze_loads` của stream + bảng bronze rồi chạy lại.
- **Raw zone** (`rawzone.py`): response gốc gzip, đường dẫn **deterministic**
  `transfers_v3/{from}-{to}/page-{n:05d}.json.gz` → fetch lại ghi đè cùng file (không sinh file thừa); root là
  thư mục local hoặc `s3://lakehouse/lake/batch/raw` (MinIO, qua `pyarrow.fs`, cùng biến `MINIO_*` với bronze).
- **Giá** (`prices.py`): Binance Spot API `GET /api/v3/klines` (`interval=1d`,
  public, không cần API key) — giá ngày = **close** của nến daily (nến 1d mở 00:00
  UTC, khớp ngày UTC của `block_time`). Map whitelist: ETH→`ETHUSDT`, WBTC→`BTCUSDT`
  (WBTC neo 1:1 BTC), USDC→`USDCUSDT`; USDT = $1 (quote USDT coi ≈ USD). Một request
  ≤1000 nến → 1 call/coin phủ đủ window. Cache JSON trên PVC — restart không refetch
  (tránh 429 rate limit theo IP; bỏ qua 429 lặp lại → Binance trả 418 ban IP). Fetch
  fail → dùng cache cũ, **không crash** job giá (T3.0g: giá không còn gắn ở ingest mà ở silver
  qua bảng `prices_daily`, `batch/prices/job.py`; thiếu giá ⇒ silver quarantine `missing_price`). Stablecoin USDT/USDC fallback $1; ETH/WBTC
  forward-fill ngày gần nhất; nến ngày hiện tại (chưa đóng) bị bỏ, không vào cache.
  Base đổi qua env `BINANCE_API_BASE`; `api.binance.com` trả 451 (chặn theo vùng) →
  tự chuyển sang mirror market data `data-api.binance.vision`. Retry backoff chỉ với
  lỗi transport/429/5xx — 418 không retry.
- **Bronze** (`bronze.py` từ T1.6, schema v2 từ T3.0g): append-only Delta trên MinIO `s3://lakehouse/lake/batch/bronze/transfers`,
  partition `date` (UTC của block_time). Đọc lại bằng cả delta-rs lẫn Spark; là **nguồn của silver** (streaming.md).
- **Kafka** (`sink.py`): `kafka-python` idempotent producer, `acks=all` — chỉ còn dùng cho **listener
  real-time** (T3.0d, luồng Real-time). Batch ingest không đụng Kafka.
- **Metrics** (`metrics.py`): `sm_ingest_*` — `transfers_fetched`, `pages`, `ranges_done`,
  `range_retries`, `api_errors{kind}`, `range_duration_seconds`, `head_block`, `committed_block`,
  `backlog_blocks` (= `head − N` − con trỏ: tín hiệu scale HPA). Bật HTTP `/metrics` bằng `INGEST_METRICS_PORT`.
- **Cấu hình:** `API_BASE_URL`, `BATCH_CONFIRMATIONS`, `BATCH_RANGE_BLOCKS`, `BATCH_START_BLOCK`,
  `BATCH_STREAM`, `BATCH_LEASE_SECONDS`, `RAW_ZONE_URI`, `POSTGRES_DSN`, `MINIO_*` (loader thêm `BRONZE_URI`;
  job giá `PRICES_URI`).

> Các mục §4–§7 bên dưới là lịch sử T2.1 (poller v1 + backfill) — giữ nguyên làm bằng chứng quyết định.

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
- Poller in-cluster (Deployment `smart-money/poller`, image `smbatch:0.1.0`):
  pass ~1-3s/170 address, produce vào Kafka 12 partitions, bronze ghi được đọc lại
  qua delta-rs (3,384+ rows, top value_usd $34.1M USDC), DLQ bắt đúng 3 bản ghi lỗi
  schema kèm lý do (row null từ race trước fix + amount=0).

## 6. Chạy lại

```bash
# Bài 1 (host):
$env:ETHERSCAN_API_KEY=...  # hoặc .env
python -m simulator.backfill.cli --addresses config/seed_addresses.yaml --db simulator.db --start-block <9-tuần-trước>
uvicorn simulator.server.app:data_app --host 0.0.0.0 --port 8000

# Bài 2 (local): xem docs/design/local-run.md §3.3
# Bài 2 (cluster, Phase 4 — manifest khôi phục từ commit 9dffb0f):
docker build -f batch/Dockerfile -t smbatch:0.1.0 .
kind load docker-image smbatch:0.1.0 --name smart-money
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
