# SmartMoney Quant — hệ thống phân tích on-chain ETH kiểu CryptoQuant

Hứng dữ liệu ERC-20/ETH crawl được (Data API v1 của simulator — Etherscan thật hoặc dữ liệu tổng hợp),
tính các chỉ số dòng tiền sàn / smart money, kết hợp dữ liệu thị trường thật (Binance, CoinGecko), phục vụ
dashboard giống trang [CryptoQuant ETH Summary](https://cryptoquant.com/asset/eth/summary).

## 1. Luồng dữ liệu (Lambda)

```mermaid
flowchart LR
  SIM["Simulator — Data API v1<br/>Etherscan crawl / synthetic"] --> POL["poller ×2 shard<br/>quality gate · giá · DLQ"]
  BIN["Binance spot + futures"] --> MP["market-poller"]
  POL --> K1["Kafka transfers.v1 (12p)"]
  POL --> DLQ["transfers.v1.dlq"]
  MP --> K2["Kafka market.v1"]
  K1 --> ST["SPEED: smart-money-stream<br/>7 query · append/update/complete"]
  K2 --> ST
  ST --> BR[("Delta bronze (MinIO, S3A)")]
  ST --> CS[("Cassandra serving")]
  BR --> BA["BATCH (Airflow 01:30 UTC)<br/>daily.py → analytics.py"]
  BA --> SV[("Delta silver/gold")]
  BA --> CS
  CS --> API["metrics-api ×3 (HPA)<br/>+ Redis Sentinel cache"]
  CG["CoinGecko"] --> API
  API --> FE["Frontend React<br/>Summary · Metric · Exchanges · Alerts · Wallet"]
```

- **Speed layer** cho số tạm thời trong vài giây; **batch layer** đọc lại bronze bất biến và GHI ĐÈ số
  chính thức (sửa dữ liệu đến trễ quá watermark, bản trùng ngoài cửa sổ dedup).
- Mọi chỉ số định nghĩa một lần trong `smplatform/metrics/core.py` (Python thuần) — Spark stream/batch
  dùng cùng quy tắc; chế độ demo và unit test dùng trực tiếp bản Python.

## 2. Chỉ số (ETH)

| Nhóm | Chỉ số | Nguồn |
|---|---|---|
| Exchange Flows | Exchange Reserve · Netflow · Inflow · Outflow · Whale Ratio (top-10 / tổng nạp) | on-chain |
| Smart Money | Smart Money Netflow (FUND_MM) · Fund → Exchange Flow · Whale-to-Exchange Alerts (≥ $1M) | on-chain |
| Market Data | Price · Funding Rates · Open Interest · Taker Buy Sell Ratio | Binance |
| Header | giá, 24h/7d %, market cap, volume 24h, circulating supply | CoinGecko (fallback Binance) |

Quy tắc dòng tiền: inflow sàn X = chuyển tới ví X từ ví **không thuộc X** (loại chuyển nội bộ hot↔cold);
"Total" cộng mọi sàn. Trạng thái 24h (Bullish/Neutral/Bearish) so giá trị 24h với phân phối 30 ngày của
chính chỉ số (z-score / phân vị) — `smplatform/metrics/signals.py`. **Không phải khuyến nghị đầu tư.**

**Exchange Reserve tuyệt đối** cần số dư nền của ví sàn tại thời điểm bắt đầu theo dõi
(`config/exchange_baseline.yaml`, key `eth_balance: {Binance: …}` — lấy từ Etherscan `balancemulti`).
Chưa có file → reserve **tương đối** (Δ từ đầu kỳ), frontend ghi rõ "Δ từ đầu kỳ".

## 3. Thành phần mã nguồn

| Thư mục | Vai trò |
|---|---|
| `platform/src/smplatform/ingest/` | `poller.py` (Data API → Kafka, shard, cursor Redis, at-least-once) · `quality.py` · `market_poller.py` · `replay.py` (SQLite crawl → quality gate → JSON lines cho Spark local, gộp nhiều DB) |
| `platform/src/smplatform/market.py` | Binance/CoinGecko client (retry + circuit breaker), `PriceBook` quy đổi USD |
| `platform/src/smplatform/metrics/` | `catalog.py` (định nghĩa chỉ số) · `core.py` (công thức tham chiếu) · `signals.py` |
| `platform/src/smplatform/stream/job.py` | Speed layer — 7 query Structured Streaming |
| `platform/src/smplatform/batch/` | `daily.py` (silver, restate, reserve, whale ratio, HHI UDAF, pivot, bucketing, hồ sơ ví) · `analytics.py` (tương quan trễ, hit-rate, KMeans, PageRank, motif) |
| `platform/src/smplatform/serve/` | FastAPI `api.py` · `service.py` · `repository.py` (Memory / Cassandra) · `schema.cql` · `demo.py` · `lake.py` (đọc lớp gold Delta bằng delta-rs) |
| `platform/web/` | Frontend React + TypeScript + ECharts |
| `platform/dags/smart_money_daily.py` | Airflow: daily_metrics → analytics (SparkKubernetesOperator) |
| `simulator/src/simulator/seeding/market.py` | Dữ liệu demo tổng hợp 60 ngày (có dump trực tiếp + dump nhiều bước) |
| `simulator/src/simulator/backfill/` | Crawl Etherscan **API V2** (`chainid=1`; V1 đã ngừng) — phân trang theo cửa sổ block (trần 1.000 bản ghi/lần của gói free, page×offset ≤ 10.000), watermark để chạy tiếp, `--days`, `--no-raw` |
| `simulator/scripts/scan_cex_activity.py` | Chọn ví NÓNG đang hoạt động của 13 sàn từ Dune Spellbook (commit pin) → `config/cex_hot_wallets.txt` → `build_seed_addresses.py` gộp vào danh bạ |
| `scripts/local-pipeline.sh` | Toàn bộ pipeline Spark trên laptop với dữ liệu crawl thật: replay → stream → batch → analytics → API `--lake` |
| `infra/k8s/base/app/` | simulator · poller · market-poller · SparkApplication stream · metrics-api (HPA, PDB) · job schema Cassandra |

## 4. Chạy

**Demo trên laptop (không cần cluster):**

```bash
cd simulator && PYTHONPATH=src python -m simulator.seeding.market --db simulator.db --days 60
cd ../platform/web && npm ci && npm run build
cd ../src && python -m smplatform.serve --demo ../../simulator/simulator.db   # http://localhost:8080
```

Phát triển frontend: `npm run dev` (http://localhost:5173, proxy `/api` → :8080).

**Dữ liệu thật (Etherscan) + pipeline Spark trên laptop:** key để trong `.env` ở gốc repo
(`ETHERSCAN_API_KEY=…`, đã gitignore; `cluster-up.sh` tự tạo Secret `etherscan-api-key` từ file này).

```bash
set -a && source .env && set +a && cd simulator
# ví quỹ / MM (eth-labels) — giữ payload thô để kiểm toán
PYTHONPATH=src python -m simulator.backfill.cli --addresses ../config/seed_addresses.yaml --db real.db --days 90
# ví nóng sàn (Spellbook) — khối lượng lớn: tiến trình riêng, DB riêng, không lưu payload thô
PYTHONPATH=src python -m simulator.backfill.cli --addresses <danh-bạ-chỉ-ví-nóng>.yaml --db real_cex.db --days 90 --no-raw
cd .. && DB="simulator/real.db simulator/real_cex.db" PYTHON=<python3.12> ./scripts/local-pipeline.sh   # → http://localhost:8080
```

Gói free Etherscan: 3 lệnh/giây, 100k lệnh/ngày, 1.000 bản ghi/lệnh. Thực tế bị giới hạn bởi độ trễ
(~0,4–1,1 lệnh/giây mỗi tiến trình) → crawl ví quỹ và ví sàn chạy song song, `replay` gộp hai DB bằng
`ATTACH … UNION` (transfer quỹ → sàn có ở cả hai DB chỉ tính một lần).

**Trên cluster:** `./scripts/cluster-up.sh` (staging) hoặc `./scripts/gcp.sh deploy` (GKE) — dashboard:
`kubectl -n smart-money port-forward svc/metrics-api 8080:80`.

## 5. Đã kiểm chứng (13/10/2026, máy local)

| Kiểm tra | Kết quả |
|---|---|
| Unit test platform (core, signals, quality gate, poller, circuit breaker, API) | 48 passed |
| Demo end-to-end: 72.332 transfer (60 ngày) → quality gate → chỉ số → API → frontend | 100% hợp lệ; header khớp CoinGecko thật |
| Spark local (Java 17, file source thay Kafka): stream → bronze → batch → gold → analytics | chạy hết, không lỗi |
| **Đối chiếu Spark batch ↔ Python reference** — 8 chỉ số × {all, Binance, Coinbase, Wintermute} × 61 ngày | **max \|Δ\| = 0** |
| Alert: reference = batch = stream (bộ dữ liệu 71.503 dòng) | 79 = 79 = 79 |
| Dedup: bronze có 5% bản trùng cố ý (75.079) → silver | 71.503 (đúng bằng số transfer thật) |
| Pivot ngày × sàn → unpivot (`stack`) | 671 = 671 dòng |
| GraphFrames motif quỹ → ví trung gian → sàn (≤ 6 giờ) | 21 vụ dump nhiều bước (vd a16z → ví lạ → Binance, $9,2M) — né được rule trực tiếp |
| MLlib KMeans 4 cụm trên 771 ví · PageRank top 50 | chạy được (chất lượng cụm chưa đánh giá) |
| **Dữ liệu Etherscan thật** — 170 ví quỹ/MM/sàn, 90 ngày (15/07 → 13/10/2026) | 531.884 transfer (snapshot giữa chừng) → quality gate 530.810 hợp lệ, 1.074 vào DLQ (0,2%) |
| Spark local trên dữ liệu thật: stream → batch → analytics → `serve --lake` | 43.536 điểm 1h · 2.892 điểm 1d · 175.721 hồ sơ ví · KMeans 175.721 ví · 3.383 chuỗi chuyển nhiều bước (GraphFrames) |
| Dashboard Funds / Whales trên dữ liệu thật | Wintermute netflow 90 ngày −221,6K ETH; Whale Watch: Wintermute $18,95B, Bitget $9,66B, FalconX $9,30B |
| Chưa chạy | trên Kafka/Cassandra/MinIO thật (cluster tạm dừng / chưa có GCP); smoke test + drill |

Tương quan netflow ↔ lợi nhuận giá trong dữ liệu demo **không có ý nghĩa** (on-chain tổng hợp, giá thật).
Trên dữ liệu thật (chỉ ví quỹ) |corr| ≤ 0,08 với độ trễ 0–3 ngày — chưa có tín hiệu; Exchange Flows và
alert quỹ → sàn chỉ đúng nghĩa khi crawl xong ví nóng sàn (`real_cex.db`). Danh bạ cũ (eth-labels) chỉ có
ví NẠP TIỀN đã ngừng dùng của sàn (Binance: 18 giao dịch / 30 ngày) → alert = 0 trước khi có ví nóng.
