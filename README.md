# Crypto Smart Money Streaming Platform

Nền tảng dữ liệu streaming end-to-end giám sát dòng tiền on-chain của **Smart Money** (quỹ đầu tư, market maker, cá voi) — phát hiện hành vi nạp sàn xả hàng và đo lường dòng tiền ròng theo khung thời gian thực.

> Đặc tả nghiệp vụ: [`BUSINESS.md`](BUSINESS.md) · Kiến trúc K8s / Lambda: [`Doc/ARCHITECTURE.md`](Doc/ARCHITECTURE.md) · Thiết kế luồng dữ liệu: [`docs/design/`](docs/design/)

## Tổng quan kiến trúc

Monorepo gồm simulator (Bài 1) và platform (Bài 2), tiếp xúc nhau duy nhất qua **Data API** của simulator:
**v1** (poll theo địa chỉ — poller của luồng Real-time) và **v3** (kéo theo khoảng block — batch ingest của luồng Batching).
Platform chạy kiểu Lambda với **hai luồng độc lập**:

```mermaid
flowchart TB
    subgraph S1["Simulator (Bài 1) · host, không Docker"]
        direction LR
        BF["Backfill CLI<br/>Etherscan thật · pace ≤5 req/s"] --> DB[(SQLite<br/>canonical + raw)]
        DB --> MS["Mock Data API v1 + v3<br/>+ virtual clock 1x/10x/100x"]
    end
    subgraph RT["Luồng Real-time · platform/ (smplatform)"]
        direction LR
        POL["Poller"] --> K["Kafka transfers.v1 · market.v1"]
        K --> SP["Spark Structured Streaming<br/>Alert + NetFlow · exactly-once"]
        SP --> CS[("Cassandra + Redis")]
        CS --> API["Metrics API + dashboard"]
    end
    subgraph BT["Luồng Batching · batch/ (smbatch)"]
        direction LR
        BI["Batch ingest<br/>raw zone → bronze"] --> LH["Delta silver → gold<br/>registry SCD2 · baseline · GE"]
        LH --> PG[("Postgres<br/>final / retracted · reconcile_runs")]
    end
    MS -.->|"GET /v1/transfers"| POL
    MS -.->|"GET /v3/transfers"| BI
```

Delta trên MinIO (bucket `lakehouse`): luồng Real-time ghi `lake/{bronze,silver,gold}`, luồng Batching ghi
`lake/batch/{raw,bronze,silver,gold}` — mỗi bảng Delta đúng một job ghi.

**Nguyên tắc biên giới:** Platform không biết (và không cần biết) phía sau Data API là mock server hay Etherscan thật — đường code ingestion giống hệt production. Hợp đồng: [`docs/design/boundary-contract.md`](docs/design/boundary-contract.md).

## Thành phần chính

### 1. `simulator/` — Data Simulator
| Thành phần | Vai trò |
|---|---|
| `backfill/` | CLI scrape lịch sử giao dịch Etherscan thật → SQLite (pace ≤5 req/s, retry, resume) |
| `seeding/` | Sinh dữ liệu synthetic deterministic (4 kịch bản) + dữ liệu thị trường |
| `server/` | Mock Data API (FastAPI/uvicorn) + virtual clock — `/v1/*`, `/v3/head`, `/v3/transfers` (theo khoảng block, replay epoch); control plane speed/seek/loop |
| `storage/` | SQLite canonical + raw |
| `config/seed_addresses.yaml` | Danh bạ ví có nhãn từ `eth-labels` + ví nóng CEX (FUND_MM / CEX / OTHER) |

### 2. `platform/` — Luồng Real-time + serving (package `smplatform`, trên K8s)
| Thành phần | Vai trò |
|---|---|
| `ingestion/` | Poller Data API v1 → Kafka `transfers.v1`; `market_poller` (Binance) → `market.v1`; `rpc_ingester` |
| `processing/streaming/` | Spark Structured Streaming: bronze → silver → gold (alert Whale-to-Exchange, NetFlow cửa sổ trượt 10p/1p), exactly-once |
| `processing/batch/` | Phân tích hằng ngày trên lake: hồ sơ ví, deposit address, HHI, tương quan trễ, KMeans, GraphFrames |
| `serving/` | Metrics API (FastAPI) trên Cassandra + Redis cache |
| `web/` | Dashboard React kiểu CryptoQuant |
| `core/`, `infra/` | Rule nghiệp vụ, cấu hình, client ngoài |

### 3. `batch/` — Luồng Batching (package `smbatch`, local compose)
| Thành phần (`batch/src/smbatch/`) | Vai trò |
|---|---|
| `ingest/` | Batch ingest `/v3/transfers` tới `head − N` → raw zone (con trỏ/lease Postgres) + loader raw → bronze |
| `rules/` | Luật chất lượng (`quality.py`), alert + severity, NetFlow, baseline, config `gold.yaml` |
| `silver/` `prices/` `registry/` `gold/` `baseline/` | silver (kiểm tra + gắn giá + dedup) → label registry SCD2 → gold `final` / `retracted` + GE → baseline z-score |
| `serve/` | Postgres serving + đối soát (`reconcile_runs`, reliability %) |

## Xử lý nghiệp vụ

1. **Whale-to-Exchange Alert (event-level):** `From = FUND_MM ∧ To = CEX ∧ value_usd ≥ $1M` → Critical Dump Alert; loại chuyển nội bộ cùng entity.
2. **NetFlow Windowing (aggregated):** `NetFlow(E, W) = Inflow − Outflow` trên cửa sổ trượt 10 phút / bước 1 phút per entity — âm lớn = phân phối (bearish), dương lớn = tích lũy (bullish).
3. **Alpha analysis:** nối alert/NetFlow với chuỗi giá, đo hit-rate so với baseline.

## Tech Stack

| Lớp | Công nghệ |
|---|---|
| Ngôn ngữ | Python 3.12 · pytest · pydantic · httpx + tenacity · FastAPI · React (dashboard) |
| Messaging | Apache Kafka 4.0 KRaft (`transfers.v1`, `market.v1`, DLQ, audit) — luồng Real-time |
| Compute | Spark 3.5 (Structured Streaming + PySpark, MLlib, GraphFrames) · Delta 3.3.2 · Java 17 |
| Storage | Delta Lake trên MinIO (S3A) · Cassandra 5 · Redis · Postgres 17 · SQLite (simulator) · Hive Metastore |
| Platform | Kubernetes (kind staging, EKS prod) · Helm · kustomize · Spark Operator · Airflow 3 |
| Observability | kube-prometheus-stack · Loki · Alloy · Grafana |

## Cấu trúc repo

```
├── simulator/          # Bài 1 — Data Simulator (host)
├── platform/           # Luồng Real-time + serving + web (smplatform, Dockerfile, dags/)
├── batch/              # Luồng Batching (smbatch, pyproject, Dockerfile*, compose.batch.yml)
├── config/             # seed_addresses.yaml, gold.yaml, manual_labels.yaml, synthetic ground truth
├── infra/              # helm values, k8s (kustomize base/overlays), images, aws (eksctl, CloudFormation, CodeBuild)
├── Doc/                # kiến trúc K8s, app, GCP, drills
├── docs/design/        # thiết kế luồng dữ liệu: architecture · boundary-contract · ingestion · gold · local-run · versions
├── tasks/              # plan · todo · changelog · merge-plan-dev
├── scripts/            # cluster-up/down, local-streaming, drills, setup-spark-windows
└── docker-compose.dev.yml  # hạ tầng chung local (profile platform / streaming)
```

## Chạy nhanh

**Dashboard ETH kiểu CryptoQuant (demo trên laptop, không cần cluster):** xem [`Doc/APP.md`](Doc/APP.md) §4.

```bash
# Bài 1 — Simulator (không cần Docker)
ETHERSCAN_API_KEY=... python -m simulator.backfill.cli --addresses config/seed_addresses.yaml
python -m simulator.server   # data plane :8000 + control plane :8001, chung 1 virtual clock

# Hạ tầng chung (Kafka 4.0 · MinIO · Postgres 17)
docker compose -f docker-compose.dev.yml --profile platform up -d

# Test
(cd simulator && pytest) ; (cd platform && pytest) ; (cd batch && pytest)
```

### Luồng Batching trên laptop

Runbook đầy đủ: [`docs/design/local-run.md`](docs/design/local-run.md). Batch ingest + publish chạy trên host, job Spark chạy trong container:

```bash
pip install -e "./batch[dev]"
docker compose -f docker-compose.dev.yml -f batch/compose.batch.yml --profile jobs run --rm spark-job -m smbatch.silver.job ...
```

### Streaming thật trên laptop (Kafka)

`scripts/local-pipeline.sh` chỉ chạy batch từ file `.json.gz`. `scripts/local-streaming.sh` dựng đủ chuỗi real-time:

```
real.db → simulator (100 block/s) → poller ─┬→ Kafka transfers.v1 (12 partition) ─→ Spark Streaming (15s/lô) → Cassandra + Delta → dashboard
          Binance → market-poller ──────────┼→ Kafka market.v1                    ↗
                                            └→ Kafka transfers.v1.dlq
```

```bash
uv pip install --python .venv/bin/python -e 'platform[ingest,serve,spark]' -e simulator
scripts/local-streaming.sh up       # Kafka + Cassandra + Redis (docker) và 5 tiến trình host
scripts/local-streaming.sh status   # head simulator, bản ghi trên topic, lag từng query Spark, số dòng Cassandra
scripts/local-streaming.sh logs stream
scripts/local-streaming.sh down     # dừng, giữ dữ liệu · reset = xoá volume + checkpoint, phát lại từ đầu
```

Dashboard: http://localhost:8088 (đọc Cassandra, số tự cập nhật). Biến môi trường: `SPEED` (block/giây, mặc định 100), `START_AT` (`min` | `max` | số block | `-N`), `PORT`, `CORES`, `DRIVER_MEMORY` (mặc định 2g), `TRIGGER`. Cần khoảng 4–5 GB RAM: Kafka 1 GB, Cassandra 1,5 GB, Spark 2 GB.

| Thành phần | Địa chỉ | Ghi chú |
|---|---|---|
| Kafka | `localhost:9092` (host) · `kafka:29092` (trong compose) | KRaft 1 node, topic giống `infra/k8s/base/jobs/kafka-topics.yaml`, RF=1 |
| Cassandra | `localhost:9042` | DC `dc1`, keyspace `smart_money` RF=1, schema từ `schema.cql` |
| Redis | `localhost:6380` | cursor poller → restart poller không đẩy lại lịch sử |
| Simulator | `:8000` data · `:8001` control | `POST /control/speed {"speed": 500}` để tua nhanh |
| Poller metrics | `:9108/metrics` | `poller_lag_blocks`, `poller_records_total` |

Cluster K8s đầy đủ: `./scripts/cluster-up.sh` (kind) → Helm install qua `infra/helm/`.

## Tài liệu

- [`BUSINESS.md`](BUSINESS.md) — đặc tả bài toán nghiệp vụ
- [`Doc/ARCHITECTURE.md`](Doc/ARCHITECTURE.md) — kiến trúc Lambda trên Kubernetes, HA, bố cục lakehouse
- [`docs/design/architecture.md`](docs/design/architecture.md) — kiến trúc luồng dữ liệu (AD9/AD10) + mapping 11 yêu cầu rubric
- [`docs/design/boundary-contract.md`](docs/design/boundary-contract.md) — hợp đồng Data API
- [`docs/design/local-run.md`](docs/design/local-run.md) — runbook luồng Batching
- [`docs/design/infra-ram.md`](docs/design/infra-ram.md) — ngân sách RAM cluster
- [`tasks/plan.md`](tasks/plan.md) — kế hoạch triển khai · [`tasks/merge-plan-dev.md`](tasks/merge-plan-dev.md) — kế hoạch gộp vào `dev`

---

## Cập nhật thiết kế — 2026-10-05

> **Lý do:** nghiên cứu bài toán thực tế (Whale Alert, Glassnode, CryptoQuant, Nansen, Uber, Twitter, Netflix) và chốt định hướng **"hệ thống là nhân vật chính"**: nghiệp vụ giữ nguyên 3 bài toán, phần bổ sung là các yêu cầu chất lượng đo được giúp nền tảng chứng minh năng lực theo 11 rubric.

- [`BUSINESS.md`](BUSINESS.md) → **phụ lục mục 7**: yêu cầu chất lượng & mở rộng (3 nghiệp vụ giữ nguyên; multi-hop, adaptive threshold, signal lifecycle, holdings context, token index, reliability score).
- [`docs/design/architecture.md`](docs/design/architecture.md) → **phụ lục mục 9**: workstream kỹ thuật (3 nghiệp vụ + 4 cơ chế chất lượng, ưu tiên + thứ tự cắt), SLO bảng, load profiles "Market Event Day", ma trận bằng chứng rubric, mở rộng Not Doing.

Chú ý:

Dimensional modeling: chưa có. Gold hiện chỉ là aggregate tables; chưa định nghĩa fact/dim, và đặc biệt Label Registry nên là dimension chuẩn SCD Type 2 — label ví thay đổi theo thời gian (đúng điều Glassnode phải restatement), và SCD2 là cách chuẩn để provisional→final re-statement tra đúng label tại event-time. Điều này rẻ mà nâng chuẩn chuyên môn rõ rệt.
Chưa có catalog bảng (schema từng bảng bronze/silver/gold nằm rải rác trong prose). → Đề xuất: docs/design/data-model.md — fact transfers (bronze/silver), dims label_registry (SCD2), tokens, dates; gold là các aggregate view. ~1 buổi.
