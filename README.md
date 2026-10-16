# Crypto Smart Money Streaming Platform

Nền tảng dữ liệu streaming end-to-end giám sát dòng tiền on-chain của **Smart Money** (quỹ đầu tư, market maker, cá voi) — phát hiện hành vi nạp sàn xả hàng và đo lường dòng tiền ròng theo khung thời gian thực.

> Đặc tả nghiệp vụ: [`BUSINESS.md`](BUSINESS.md) · Thiết kế chi tiết: [`docs/design/`](docs/design/)

## Tổng quan kiến trúc

Hệ thống tách thành **2 module độc lập** trong một monorepo, tiếp xúc nhau duy nhất qua **Data API v3** — 2 kênh cùng dữ liệu: `WS /v3/stream` (đẩy real-time) và `GET /v3/transfers` (kéo theo khoảng block). Platform thu thập bằng **2 luồng độc lập**: real-time → Kafka (luồng Real-time) và lịch sử đã chốt → lakehouse (luồng Batching):

```mermaid
flowchart TB
    subgraph S1["Simulator (Bài 1) · host, không Docker"]
        direction LR
        BF["Backfill CLI<br/>Etherscan thật · pace ≤5 req/s"] --> DB[(SQLite<br/>canonical + raw)]
        DB --> MS["Mock Data API server<br/>+ virtual clock 1x/10x/100x"]
    end
    subgraph S2["Platform (Bài 2) · docker compose local → Kubernetes (Phase 4)"]
        direction LR
        LIS["Listener real-time<br/>chỉ chuyển tiếp → Kafka"] --> K["Kafka transfers.v1"]
        K --> SP["Spark Structured Streaming<br/>Alert + NetFlow (luồng Real-time)"]
        SP --> SV["Postgres + alerts.v1<br/>→ Streamlit / Telegram"]
        BI["Batch ingest (đã chốt)<br/>raw zone + bronze"] --> LH["Delta Lakehouse<br/>bronze → silver → gold"]
        LH --> SB["Spark Batch<br/>đối soát · nhãn · baseline · alpha"]
        SB --> SV
        SB -.->|"nhãn + baseline"| SP
    end
    MS -.->|"WS /v3/stream"| LIS
    MS -.->|"GET /v3/transfers"| BI
```

**Nguyên tắc biên giới:** Platform không biết (và không cần biết) phía sau Data API là mock server hay Etherscan thật — đường code ingestion giống hệt production. Hợp đồng: [`docs/design/boundary-contract.md`](docs/design/boundary-contract.md).

## Thành phần chính

### 1. `simulator/` — Data Simulator
| Thành phần | Vai trò |
|---|---|
| `backfill/` | CLI scrape lịch sử giao dịch Etherscan thật → SQLite (pace ≤5 req/s, retry, resume) |
| `seeding/` | Sinh dữ liệu synthetic deterministic: 4 kịch bản (dump trực tiếp, chuyển nội bộ, dump qua trung gian, inflow+outflow hỗn hợp) |
| `server/` | Mock Data API (FastAPI/uvicorn) + virtual clock — hiện chạy v1 (`/v1/head`, `/v1/transfers`); đích v3.1: `/v3/transfers` + `WS /v3/stream` (T3.0/T3.0s); control plane speed/seek/loop |
| `config/seed_addresses.yaml` | Danh sách 50 ví để backfill (seed v2, từ `eth-labels`); tới phase K8s cũng tạm làm **nguồn nhãn gốc** của label registry (cùng `config/manual_labels.yaml` + deposit address suy ra — sau thay bằng eth-labels đầy đủ) |

### 2. `platform/` — Data Platform (local docker compose; K8s ở Phase 4)
| Thành phần | Vai trò |
|---|---|
| `contracts/` | Schema pydantic `Transfer` v1 (nội bộ Platform) |
| `ingest/` | **Batch ingest** (`/v3/transfers` tới `head − N` → raw zone, con trỏ/lease Postgres) + **loader raw → bronze** (bronze v2, không lọc) — đã chạy. Đích còn lại: **listener real-time** (`WS /v3/stream` → Kafka — T3.0d) |
| `rules/` | Rule nghiệp vụ dùng chung cho 2 luồng: alert Whale-to-Exchange + severity, NetFlow cửa sổ trượt 10p/1p, config `gold.yaml`, label registry |
| `realtime/` | Luồng Real-time (AD9, T3.1 — chưa có): Kafka → `rules` → Postgres `provisional` + `alerts.v1` |
| `batch/` | Luồng Batching (AD9): `silver/` (làm sạch + dedup, exactly-once qua checkpoint + foreachBatch idempotent) → `registry/` (label registry v2: seed + nhãn tay + deposit address suy ra, SCD2 theo event-time) → `gold/` (`final` + GE validation); sau này alpha, benchmark tuning (AQE/CBO) |
| `spark.py` | Spark session dùng chung (Delta, jars, MinIO) |
| `serve/` | Serving: Postgres (hot, 30 ngày) + Streamlit dashboard |

## Xử lý nghiệp vụ

1. **Whale-to-Exchange Alert (event-level):** `From = FUND_MM ∧ To = CEX ∧ value_usd ≥ $1M` → Critical Dump Alert; loại chuyển nội bộ cùng entity.
2. **NetFlow Windowing (aggregated):** `NetFlow(E, W) = Inflow − Outflow` trên cửa sổ trượt 10 phút / bước 1 phút per entity — âm lớn = phân phối (bearish), dương lớn = tích lũy (bullish).
3. **Alpha analysis:** nối alert/NetFlow với chuỗi giá, đo hit-rate so với baseline.

## Tech Stack

| Lớp | Công nghệ |
|---|---|
| Ngôn ngữ | Python 3.12 · pytest · pydantic · httpx + tenacity · FastAPI |
| Messaging | Apache Kafka 4.0 (`transfers.v1`, `alerts.v1`) — chỉ luồng Real-time |
| Compute | Spark 3.5 (Structured Streaming + PySpark) · Java 17 |
| Storage | Delta Lake · MinIO (S3) · SQLite (simulator) · Postgres 17 (serving) |
| Platform | docker compose (tuần 4–6) → Kubernetes kind/k3d · Helm (Bitnami) · HPA (Phase 4) |
| Observability | kube-prometheus-stack · Grafana · Loki · kafka-exporter — tích hợp cuối cùng, sau K8s |
| Serving | Streamlit |

## Cấu trúc repo

```
├── simulator/          # Bài 1 — Data Simulator (chạy trên host, không Docker)
│   ├── src/simulator/  # backfill · seeding · server · clock · db
│   └── tests/          # golden fixtures data_api_v1
├── platform/           # Bài 2 — Data Platform (local compose; K8s ở Phase 4)
│   ├── src/smplatform/ # ingest · rules · batch (silver, registry, gold) · serve · contracts
│   └── tests/          # golden fixtures transfer_v1
├── config/             # seed_addresses.yaml (danh bạ ví dùng chung), gold.yaml
├── docs/design/        # architecture · boundary-contract · local-run · gold · streaming · ingestion
├── scripts/            # setup-spark-windows, build fixtures
└── docker-compose.dev.yml  # Kafka · MinIO · Postgres
```

## Chạy nhanh

```bash
# Bài 1 — Simulator (không cần Docker)
ETHERSCAN_API_KEY=... python -m simulator.backfill.cli --addresses config/seed_addresses.yaml
python -m simulator.server.run --db simulator.db     # :8000 data + :8001 control, chung clock

# Bài 2 — Platform (local: stateful trong compose, ứng dụng chạy trên host)
docker compose -f docker-compose.dev.yml --profile platform up -d
#   Kafka localhost:9092 · MinIO :9000/:9001 · Postgres :5432

# Test
pytest
```

Runbook end-to-end (thu thập → Kafka → stream; bronze → silver → gold; checklist kiểm tra): [`docs/design/local-run.md`](docs/design/local-run.md).
Thứ tự tích hợp: **luồng dữ liệu (local) → K8s → observability**. K8s (bắt buộc theo môn học) làm ở **Phase 4 (tuần 7–8)** sau khi luồng dữ liệu đã chốt trên local — manifest CP1 khôi phục từ commit `9dffb0f` (thư mục `infra/` sẽ xuất hiện lại khi đó). Prometheus/Grafana/Loki tích hợp **cuối cùng, sau K8s**.

## Tài liệu

- [`BUSINESS.md`](BUSINESS.md) — đặc tả bài toán nghiệp vụ
- [`docs/design/architecture.md`](docs/design/architecture.md) — kiến trúc chi tiết + mapping 11 yêu cầu rubric
- [`docs/design/boundary-contract.md`](docs/design/boundary-contract.md) — hợp đồng Data API v3
- [`docs/design/local-run.md`](docs/design/local-run.md) — chạy luồng dữ liệu end-to-end trên local (không K8s)
- [`tasks/plan.md`](tasks/plan.md) — kế hoạch triển khai 10 tuần

---

## Cập nhật thiết kế — 2026-10-05

> **Lý do:** nghiên cứu bài toán thực tế (Whale Alert, Glassnode, CryptoQuant, Nansen, Uber, Twitter, Netflix) và chốt định hướng **"hệ thống là nhân vật chính"**: nghiệp vụ giữ nguyên 3 bài toán, phần bổ sung là các yêu cầu chất lượng đo được giúp nền tảng chứng minh năng lực theo 11 rubric.

- [`BUSINESS.md`](BUSINESS.md) → **phụ lục mục 7**: yêu cầu chất lượng & mở rộng (3 nghiệp vụ giữ nguyên; multi-hop, adaptive threshold, signal lifecycle, holdings context, token index, reliability score).
- [`docs/design/architecture.md`](docs/design/architecture.md) → **phụ lục mục 9**: workstream kỹ thuật (3 nghiệp vụ + 4 cơ chế chất lượng, ưu tiên + thứ tự cắt), SLO bảng, load profiles "Market Event Day", ma trận bằng chứng rubric, mở rộng Not Doing.

Chú ý:

Dimensional modeling: chưa có. Gold hiện chỉ là aggregate tables; chưa định nghĩa fact/dim, và đặc biệt Label Registry nên là dimension chuẩn SCD Type 2 — label ví thay đổi theo thời gian (đúng điều Glassnode phải restatement), và SCD2 là cách chuẩn để provisional→final re-statement tra đúng label tại event-time. Điều này rẻ mà nâng chuẩn chuyên môn rõ rệt.
Chưa có catalog bảng (schema từng bảng bronze/silver/gold nằm rải rác trong prose). → Đề xuất: docs/design/data-model.md — fact transfers (bronze/silver), dims label_registry (SCD2), tokens, dates; gold là các aggregate view. ~1 buổi.