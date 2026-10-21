# Crypto Smart Money Streaming Platform

Nền tảng dữ liệu streaming end-to-end giám sát dòng tiền on-chain của **Smart Money** (quỹ đầu tư, market maker, cá voi) — phát hiện hành vi nạp sàn xả hàng và đo lường dòng tiền ròng theo khung thời gian thực.

> Đặc tả nghiệp vụ: [`BUSINESS.md`](BUSINESS.md) · Thiết kế chi tiết: [`docs/design/`](docs/design/)

## Tổng quan kiến trúc

Hệ thống tách thành **2 module độc lập** trong một monorepo, tiếp xúc nhau duy nhất qua **Data API v1** (HTTP contract):

```mermaid
flowchart TB
    subgraph S1["Simulator (Bài 1) · host, không Docker"]
        direction LR
        BF["Backfill CLI<br/>Etherscan thật · pace ≤5 req/s"] --> DB[(SQLite<br/>canonical + raw)]
        DB --> MS["Mock Data API server<br/>+ virtual clock 1x/10x/100x"]
    end
    subgraph S2["Platform (Bài 2) · Kubernetes"]
        direction LR
        IN["Poller Ingestion<br/>quality gate · raw zone · bronze"] --> K["Kafka transfers.v1"]
        K --> SP["Spark Structured Streaming<br/>Alert + NetFlow · exactly-once"]
        SP --> LH["Delta Lakehouse<br/>silver → gold"]
        LH --> SB["Spark Batch<br/>validation · alpha · tuning"]
        SB --> SV["Postgres + Streamlit"]
    end
    MS -.->|"Data API v1 (HTTP)"| IN
```

**Nguyên tắc biên giới:** Platform không biết (và không cần biết) phía sau Data API là mock server hay Etherscan thật — đường code ingestion giống hệt production. Hợp đồng: [`docs/design/boundary-contract.md`](docs/design/boundary-contract.md).

## Thành phần chính

### 1. `simulator/` — Data Simulator
| Thành phần | Vai trò |
|---|---|
| `backfill/` | CLI scrape lịch sử giao dịch Etherscan thật → SQLite (pace ≤5 req/s, retry, resume) |
| `seeding/` | Sinh dữ liệu synthetic deterministic: 4 kịch bản (dump trực tiếp, chuyển nội bộ, dump qua trung gian, inflow+outflow hỗn hợp) |
| `server/` | Mock Data API v1 (FastAPI/uvicorn) + virtual clock — data plane `/v1/head`, `/v1/transfers`; control plane speed/seek/loop |
| `contracts/` | Schema pydantic dùng chung |
| `config/seed_addresses.yaml` | Danh bạ ~100–300 ví có nhãn từ `eth-labels` (FUND_MM / CEX / OTHER) |

### 2. `platform/` — Data Platform (trên K8s)
| Thành phần | Vai trò |
|---|---|
| `ingest/` | Poller đọc Data API v1 → quality gate → raw zone + bronze → Kafka `transfers.v1` |
| `stream/` | Spark Structured Streaming: **Alert Job** (Whale-to-Exchange) + **NetFlow Job** (cửa sổ trượt 10p/1p), exactly-once qua checkpoint + idempotent foreachBatch |
| `batch/` | Spark batch: validation (Great Expectations), alpha analysis, benchmark tuning (AQE/CBO) |
| `serve/` | Serving: Postgres (hot, 30 ngày) + Streamlit dashboard |

## Xử lý nghiệp vụ

1. **Whale-to-Exchange Alert (event-level):** `From = FUND_MM ∧ To = CEX ∧ value_usd ≥ $1M` → Critical Dump Alert; loại chuyển nội bộ cùng entity.
2. **NetFlow Windowing (aggregated):** `NetFlow(E, W) = Inflow − Outflow` trên cửa sổ trượt 10 phút / bước 1 phút per entity — âm lớn = phân phối (bearish), dương lớn = tích lũy (bullish).
3. **Alpha analysis:** nối alert/NetFlow với chuỗi giá, đo hit-rate so với baseline.

## Tech Stack

| Lớp | Công nghệ |
|---|---|
| Ngôn ngữ | Python 3.12 · pytest · pydantic · httpx + tenacity · FastAPI |
| Messaging | Apache Kafka 4.0 (`transfers.v1` + DLQ) |
| Compute | Spark 3.5 (Structured Streaming + PySpark) · Java 17 |
| Storage | Delta Lake · MinIO (S3) · SQLite (simulator) · Postgres 17 (serving) |
| Platform | Kubernetes kind/k3d · Helm (Bitnami) · HPA |
| Observability | kube-prometheus-stack · Loki · Grafana |
| Serving | Streamlit |

## Cấu trúc repo

```
├── simulator/          # Bài 1 — Data Simulator (chạy trên host, không Docker)
│   ├── src/simulator/  # backfill · seeding · server · clock · db
│   └── tests/          # golden fixtures data_api_v1
├── platform/           # Bài 2 — Data Platform (chạy trên K8s)
│   ├── src/smplatform/ # ingest · stream · batch · serve · contracts
│   └── tests/          # golden fixtures transfer_v1
├── config/             # seed_addresses.yaml (danh bạ ví dùng chung)
├── infra/              # k8s manifests + helm values (Kafka/MinIO/Postgres)
├── docs/design/        # architecture · boundary-contract · infra-ram
├── scripts/            # cluster-up/down (kind), ram-report
└── docker-compose.dev.yml
```

## Chạy nhanh

**Dashboard ETH kiểu CryptoQuant (demo trên laptop, không cần cluster):** xem [`Doc/APP.md`](Doc/APP.md) §4.


```bash
# Bài 1 — Simulator (không cần Docker)
ETHERSCAN_API_KEY=... python -m simulator.backfill.cli --addresses config/seed_addresses.yaml
python -m simulator.server   # data plane :8000 + control plane :8001, chung 1 virtual clock

# Bài 2 — Platform (dev stack không cần K8s)
docker compose -f docker-compose.dev.yml --profile platform up -d   # Kafka 4.0 · MinIO · Postgres 17

# Test
pytest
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
- [`docs/design/architecture.md`](docs/design/architecture.md) — kiến trúc chi tiết + mapping 11 yêu cầu rubric
- [`docs/design/boundary-contract.md`](docs/design/boundary-contract.md) — hợp đồng Data API v1
- [`docs/design/infra-ram.md`](docs/design/infra-ram.md) — ngân sách RAM cluster
- [`tasks/plan.md`](tasks/plan.md) — kế hoạch triển khai 10 tuần

---

## Cập nhật thiết kế — 2026-10-05

> **Lý do:** nghiên cứu bài toán thực tế (Whale Alert, Glassnode, CryptoQuant, Nansen, Uber, Twitter, Netflix) và chốt định hướng **"hệ thống là nhân vật chính"**: nghiệp vụ giữ nguyên 3 bài toán, phần bổ sung là các yêu cầu chất lượng đo được giúp nền tảng chứng minh năng lực theo 11 rubric.

- [`BUSINESS.md`](BUSINESS.md) → **phụ lục mục 7**: yêu cầu chất lượng & mở rộng (3 nghiệp vụ giữ nguyên; multi-hop, adaptive threshold, signal lifecycle, holdings context, token index, reliability score).
- [`docs/design/architecture.md`](docs/design/architecture.md) → **phụ lục mục 9**: workstream kỹ thuật (3 nghiệp vụ + 4 cơ chế chất lượng, ưu tiên + thứ tự cắt), SLO bảng, load profiles "Market Event Day", ma trận bằng chứng rubric, mở rộng Not Doing.

Chú ý:

Dimensional modeling: chưa có. Gold hiện chỉ là aggregate tables; chưa định nghĩa fact/dim, và đặc biệt Label Registry nên là dimension chuẩn SCD Type 2 — label ví thay đổi theo thời gian (đúng điều Glassnode phải restatement), và SCD2 là cách chuẩn để provisional→final re-statement tra đúng label tại event-time. Điều này rẻ mà nâng chuẩn chuyên môn rõ rệt.
Chưa có catalog bảng (schema từng bảng bronze/silver/gold nằm rải rác trong prose). → Đề xuất: docs/design/data-model.md — fact transfers (bronze/silver), dims label_registry (SCD2), tokens, dates; gold là các aggregate view. ~1 buổi.