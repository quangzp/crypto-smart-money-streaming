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
- Mọi chỉ số định nghĩa một lần trong `smplatform/core/flows.py` (Python thuần) — Spark stream/batch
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
chính chỉ số (z-score / phân vị) — `smplatform/core/signals.py`. **Không phải khuyến nghị đầu tư.**

**Exchange Reserve tuyệt đối** cần số dư nền của ví sàn tại thời điểm bắt đầu theo dõi
(`config/exchange_baseline.yaml`, key `eth_balance: {Binance: …}` — lấy từ Etherscan `balancemulti`).
Chưa có file → reserve **tương đối** (Δ từ đầu kỳ), frontend ghi rõ "Δ từ đầu kỳ".

## 3. Cấu trúc mã nguồn (theo kiến trúc Lambda)

```
platform/src/smplatform/
  core/                  nghiệp vụ thuần, không phụ thuộc hạ tầng
    transfer.py            schema Transfer v1, whitelist + contract chuẩn của token
    labels.py              Label, LabelRegistry (danh bạ ví → thực thể)
    pricing.py             MarketPoint, PriceBook (quy đổi USD)
    quality.py             quality gate → Transfer hợp lệ | Rejected (DLQ)
    flows.py               công thức tham chiếu: dòng tiền, reserve, whale ratio, alert, ví nạp, hồ sơ ví
    catalog.py · signals.py   định nghĩa chỉ số · trạng thái Bullish/Neutral/Bearish
  infra/                 hạ tầng dùng chung
    config.py              đọc danh bạ / baseline từ config/
    resilience.py          circuit breaker + retry HTTP
    redis.py               kết nối Redis (Sentinel)
    clients/               binance.py · coingecko.py
  ingestion/             tầng thu thập → Kafka
    poller.py · market_poller.py · replay.py
    ports.py               Sink, CursorStore (interface)
    adapters/              data_api.py · sink.py (Kafka) · cursor_store.py (Redis/bộ nhớ)
  processing/            Spark — lõi Lambda
    common/                settings · schemas · labels (gắn nhãn, suy luận ví nạp) · rules · io
    speed/stream.py        speed layer: Structured Streaming (7 query)
    batch/daily.py         batch layer: silver, restate chỉ số, hồ sơ ví, bucketing
    batch/analytics.py     MLlib KMeans, GraphFrames PageRank/motif, tương quan trễ
  serving/               tầng phục vụ
    api.py · service.py · cache.py · __main__.py
    repositories/          base (interface) · memory · cassandra · schema.cql
    loaders/               lake.py (gold Delta) · demo.py (SQLite)
platform/web/src/        api/ · hooks/ · lib/ · components/ · pages/
platform/dags/           Airflow: batch daily → analytics (SparkKubernetesOperator)
simulator/src/simulator/ nguồn dữ liệu: backfill/ (Etherscan V2) · seeding/ · server/ (Data API) · storage/ (SQLite)
```

Phụ thuộc một chiều: `core` ← `infra` ← `ingestion` / `processing` / `serving`; ba thành phần Lambda không
import lẫn nhau. Thêm nguồn dữ liệu mới = thêm adapter trong `ingestion/adapters/`; thêm nơi lưu serving = thêm
repository trong `serving/repositories/`. Code không dùng comment — giải thích thiết kế nằm trong `Doc/`.

## 4. Chạy

**Demo trên laptop (không cần cluster):**

```bash
cd simulator && PYTHONPATH=src python -m simulator.seeding.market --db simulator.db --days 60
cd ../platform/web && npm ci && npm run build
cd ../src && python -m smplatform.serving --demo ../../simulator/simulator.db   # http://localhost:8080
```

Phát triển frontend: `npm run dev` (http://localhost:5173, proxy `/api` → :8080).

**Dữ liệu thật (Etherscan) + pipeline Spark trên laptop:** key để trong `.env` ở gốc repo
(`ETHERSCAN_API_KEY=…`, đã gitignore; `cluster-up.sh` tự tạo Secret `etherscan-api-key` từ file này).

```bash
set -a && source .env && set +a && cd simulator
# ví quỹ / MM (eth-labels) — giữ payload thô để kiểm toán
PYTHONPATH=src python -m simulator.backfill.cli --addresses ../config/seed_addresses.yaml --db real.db --days 90
# ví nóng sàn (Spellbook) — khối lượng lớn: tiến trình riêng, DB riêng, không lưu payload thô,
# tokentx theo từng contract (USDT/USDC/WBTC) thay vì mọi token
PYTHONPATH=src python -m simulator.backfill.cli --addresses <danh-bạ-chỉ-ví-nóng>.yaml --db real_cex.db \
  --days 30 --no-raw --token-contracts
cd .. && DB="simulator/real.db simulator/real_cex.db" PYTHON=<python3.12> ./scripts/local-pipeline.sh   # → http://localhost:8080
```

Gói free Etherscan: 3 lệnh/giây, 100k lệnh/ngày, 1.000 bản ghi/lệnh. Thực tế bị giới hạn bởi độ trễ
(~0,4–1,1 lệnh/giây mỗi tiến trình) → crawl ví quỹ và ví sàn chạy song song, `replay` gộp hai DB bằng
`ATTACH … UNION` (transfer quỹ → sàn có ở cả hai DB chỉ tính một lần).

**Phạm vi dữ liệu thật (giới hạn gói free):** ví quỹ/MM 90 ngày · Binance 14 + 15 (2 ví nóng lớn nhất)
90 ngày · 16 ví nóng của 12 sàn khác (Coinbase, OKX, Bybit, KuCoin, Gemini, Crypto.com, Kraken, Bitfinex,
Upbit, Bithumb, HTX) **30 ngày**. Lý do: riêng Binance 14 mất ~8 giờ crawl cho 90 ngày; 53 ví × 90 ngày
≈ vài ngày + 20–40 GB. Hệ quả: Exchange Flows các sàn ngoài Binance chỉ đầy đủ trong 30 ngày gần nhất
(biểu đồ dài hơn có bậc nhảy tại mốc −30 ngày) và là ước lượng trên tập ví nóng đã chọn, không phải toàn sàn.

**Ví nạp tiền sàn (suy luận, giống CryptoQuant gom cụm địa chỉ nạp):** quỹ KHÔNG gửi thẳng vào ví nóng
(dữ liệu thật: 1 giao dịch quỹ → ví nóng / 90 ngày, ngược lại 7.643 lệnh ví nóng → quỹ). Mỗi khách nạp vào
một địa chỉ nạp riêng, sàn gom về ví nóng. Batch (`infer_deposits`, tham chiếu `infer_deposit_labels`) gắn
nhãn `CEX_DEPOSIT` cho ví chưa có nhãn mà ≥ 90% giá trị chuyển ra đi về đúng một sàn (≥ $1k) → bảng
`gold/deposit_addresses` (stream và analytics nạp lại khi khởi động). Quy ước:

| Giao dịch | Tính vào |
|---|---|
| quỹ → ví nạp sàn X | `fund_to_exchange`, alert quỹ → sàn (KHÔNG cộng exchange inflow) |
| ví nạp → ví nóng X (sàn gom) | `exchange_inflow` X — đại diện cho MỌI khoản khách nạp (ví khách không crawl nên không thấy lệnh nạp, nhưng lệnh gom về ví nóng thì thấy đủ) |
| ví nóng X → ví nạp X (nạp gas) | nội bộ, bị loại |

Giới hạn: chỉ thấy giao dịch có một đầu là ví đã crawl → "≥ 90% chuyển ra" tính trên phần nhìn thấy được;
lệnh gom trễ vài phút–vài giờ sau lệnh nạp.

**Bài học chất lượng dữ liệu:** dữ liệu thật có token giả mạo (address poisoning) đặt tên "USDC"/"USDT"
với contract khác → nếu lọc theo symbol sẽ bị quy giá $1. Crawler (`transform_token_tx`) và quality gate
(`token_contract_mismatch` → DLQ) đều kiểm contract chuẩn (`TOKEN_CONTRACTS`).

**Cảnh báo Telegram:** speed layer ghi mỗi alert mới (quỹ → sàn ≥ $1M) vào Kafka `alerts.v1` (key
`tx_hash:log_index`); `smplatform.notification.telegram` là consumer group `telegram-notifier` gửi tin qua
Telegram Bot API. Offset chỉ commit sau khi Telegram xác nhận (không mất tin khi mạng/Telegram lỗi), Redis
`telegram:sent:<key>` (7 ngày) chặn gửi trùng khi Spark chạy lại lô; lần chạy đầu bắt đầu từ `latest`
(không dội lịch sử, đổi bằng `TELEGRAM_START_FROM=earliest`). Cấu hình trong `.env` (mẫu `.env.example`):
`TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` (nhiều nơi nhận ngăn cách dấu phẩy), `TELEGRAM_MIN_SEVERITY`
(`HIGH` ≥ $1M | `CRITICAL` ≥ $10M), `DASHBOARD_URL`. `scripts/local-streaming.sh telegram-test` gửi tin thử;
`up` tự chạy notifier khi đã có token.

**Trên cluster:** `./scripts/cluster-up.sh` (staging) hoặc `./scripts/aws.sh deploy` (EKS) — dashboard:
`kubectl -n smart-money port-forward svc/metrics-api 8080:80`.

## 5. Đã kiểm chứng (13/10/2026, máy local)

| Kiểm tra | Kết quả |
|---|---|
| Unit test platform (core, signals, quality gate, poller, circuit breaker, API) | 49 passed |
| Demo end-to-end: 72.332 transfer (60 ngày) → quality gate → chỉ số → API → frontend | 100% hợp lệ; header khớp CoinGecko thật |
| Spark local (Java 17, file source thay Kafka): stream → bronze → batch → gold → analytics | chạy hết, không lỗi |
| **Đối chiếu Spark batch ↔ Python reference** — 8 chỉ số × {all, Binance, Coinbase, Wintermute} × 61 ngày | **max \|Δ\| = 0** |
| Alert: reference = batch = stream (bộ dữ liệu 71.503 dòng) | 79 = 79 = 79 |
| Dedup: bronze có 5% bản trùng cố ý (75.079) → silver | 71.503 (đúng bằng số transfer thật) |
| Pivot ngày × sàn → unpivot (`stack`) | 671 = 671 dòng |
| GraphFrames motif quỹ → ví trung gian → sàn (≤ 6 giờ) | 21 vụ dump nhiều bước (vd a16z → ví lạ → Binance, $9,2M) — né được rule trực tiếp |
| MLlib KMeans 4 cụm trên 771 ví · PageRank top 50 | chạy được (chất lượng cụm chưa đánh giá) |
| **Dữ liệu Etherscan thật** — 78 thực thể quỹ/MM + 53 ví sàn (90 ngày ví quỹ, Binance 14/15; 30 ngày 16 ví nóng sàn khác) | 5.556.419 transfer → quality gate 5.554.794 hợp lệ; DLQ: 1.220 amount ≤ 0 · 227 **token giả mạo** · 178 lỗi giá trị |
| Spark local: replay → stream → batch → analytics (driver 4 GB, 4 core) | silver 5.554.305 · 83.037 điểm 1h · 5.984 điểm 1d · 3.095.410 hồ sơ ví · **287.092 ví nạp sàn suy luận** |
| Alert quỹ → sàn ≥ $1M | 1.800 (80 CRITICAL ≥ $10M); lớn nhất Wintermute → Binance 1.048 lần / $4,38B, FalconX, Jump, Galaxy → Binance/Coinbase |
| Trước/sau suy luận ví nạp | alert 0 → 1.800 · "chuỗi xả nhiều bước" GraphFrames 3.383 → 1 (đa số chỉ là nạp qua ví nạp) |
| Dashboard `serve --lake` (20k ví lớn nhất + danh bạ) | nạp 5 s, RAM đỉnh 3,1 GB; Funds 30 ngày: Wintermute → sàn 506.791 ETH, Jump 105.748 ETH |
| Chưa chạy | trên Kafka/Cassandra/MinIO thật (cluster tạm dừng / chưa có GCP); smoke test + drill |

Tương quan netflow ↔ lợi nhuận giá trong dữ liệu demo **không có ý nghĩa** (on-chain tổng hợp, giá thật).
Trên dữ liệu thật |corr(netflow, lợi nhuận)| ≤ 0,08 với độ trễ 0–3 ngày — chưa có tín hiệu (một lần chạy
trung gian ra −0,34 là do inflow bị đếm thiếu, đã sửa); netflow / reserve
sàn lệch theo độ phủ ví nóng (Binance +3,9M ETH / 90 ngày, Coinbase chỉ thấy chiều nạp) → chỉ là ước lượng;
dòng tiền quỹ và quỹ → sàn đáng tin hơn. Danh bạ cũ (eth-labels) chỉ có
ví NẠP TIỀN đã ngừng dùng của sàn (Binance: 18 giao dịch / 30 ngày) → alert = 0 trước khi có ví nóng.
