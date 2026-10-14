# Crypto Smart Money Streaming Platform

Nền tảng dữ liệu streaming end-to-end giám sát dòng tiền on-chain của **Smart Money** (quỹ đầu tư, market maker, cá voi) — phát hiện hành vi nạp sàn xả hàng và đo lường dòng tiền ròng theo khung thời gian thực.

> Đặc tả nghiệp vụ: [`BUSINESS.md`](BUSINESS.md) · Thiết kế chi tiết: [`docs/design/`](docs/design/)

## Tổng quan kiến trúc

Hệ thống tách thành **2 module độc lập** trong một monorepo, tiếp xúc nhau duy nhất qua **Data API v3** (HTTP contract, transfer theo khoảng block):

```mermaid
flowchart TB
    subgraph S1["Simulator (Bài 1) · host, không Docker"]
        direction LR
        BF["Backfill CLI<br/>Etherscan thật · pace ≤5 req/s"] --> DB[(SQLite<br/>canonical + raw)]
        DB --> MS["Mock Data API server<br/>+ virtual clock 1x/10x/100x"]
    end
    subgraph S2["Platform (Bài 2) · docker compose local → Kubernetes (Phase 4)"]
        direction LR
        IN["Poller theo block<br/>quality gate → Kafka"] --> K["Kafka transfers.v1"]
        K --> SP["Spark Structured Streaming<br/>Alert + NetFlow (đường nóng)"]
        SP --> SV["Postgres + alerts.v1<br/>→ Streamlit / Telegram"]
        K --> LH["Delta Lakehouse<br/>bronze → silver → gold"]
        LH --> SB["Spark Batch<br/>đối soát · nhãn · baseline · alpha"]
        SB --> SV
        SB -.->|"nhãn + baseline"| SP
    end
    MS -.->|"Data API v3 (HTTP)"| IN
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

### 2. `platform/` — Data Platform (local docker compose; K8s ở Phase 4)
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
| Platform | docker compose (tuần 4–6) → Kubernetes kind/k3d · Helm (Bitnami) · HPA (Phase 4) |
| Observability | Prometheus · Grafana · kafka-exporter (local) → kube-prometheus-stack · Loki (Phase 4) |
| Serving | Streamlit |

## Cấu trúc repo

```
├── simulator/          # Bài 1 — Data Simulator (chạy trên host, không Docker)
│   ├── src/simulator/  # backfill · seeding · server · clock · db
│   └── tests/          # golden fixtures data_api_v1
├── platform/           # Bài 2 — Data Platform (local compose; K8s ở Phase 4)
│   ├── src/smplatform/ # ingest · stream · gold · batch · serve · contracts
│   └── tests/          # golden fixtures transfer_v1
├── config/             # seed_addresses.yaml (danh bạ ví dùng chung), gold.yaml
├── infra/              # prometheus + grafana (local); k8s/helm khôi phục ở Phase 4 (commit 9dffb0f)
├── docs/design/        # architecture · boundary-contract · local-run · gold · streaming · ingestion
├── scripts/            # setup-spark-windows, ram-report, build fixtures
└── docker-compose.dev.yml  # Kafka · MinIO · Postgres (+ observability)
```

## Chạy nhanh

```bash
# Bài 1 — Simulator (không cần Docker)
ETHERSCAN_API_KEY=... python -m simulator.backfill.cli --addresses config/seed_addresses.yaml
python -m simulator.server.run --db simulator.db     # :8000 data + :8001 control, chung clock

# Bài 2 — Platform (local: stateful trong compose, ứng dụng chạy trên host)
docker compose -f docker-compose.dev.yml --profile platform --profile observability up -d
#   Kafka localhost:9092 · MinIO :9000/:9001 · Postgres :5432 · Prometheus :9090 · Grafana :3300

# Test
pytest
```

Runbook end-to-end (poller → Kafka → stream → silver → gold, checklist kiểm tra): [`docs/design/local-run.md`](docs/design/local-run.md).
K8s (bắt buộc theo môn học) làm ở **Phase 4 (tuần 7–8)** sau khi luồng dữ liệu đã chốt trên local — manifest CP1 khôi phục từ commit `9dffb0f`.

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