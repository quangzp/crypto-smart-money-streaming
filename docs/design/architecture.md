# Smart Money Data Platform — Kiến trúc

> Domain nghiệp vụ: xem `BUSINESS.md` (Whale-to-Exchange Detection + NetFlow Windowing).
> Hợp đồng giữa hai bài con: xem `boundary-contract.md`.
> Hướng chọn: xem `docs/ideas/smart-money-data-platform.md`.

## 1. Bối cảnh

- Môn học, **4 thành viên, 10 tuần**, chấm theo rubric **11 yêu cầu kiến trúc cố định** (mục 5).
- Ràng buộc nguồn dữ liệu: không pull liên tục từ API có phí → **thu thập lịch sử trước, replay giả lập làm nguồn live**.

## 2. Hai bài con

```mermaid
flowchart TB
    subgraph BAI1["BÀI 1 — Data Simulator (owner A) · host, 0 K8s, không Docker"]
        direction LR
        BF["Backfill CLI<br/>Etherscan thật · pace ≤5 req/s"] --> DB[(SQLite<br/>canonical + raw)]
        DB --> MS["Mock Data API server<br/>+ virtual clock 1x/10x/100x"]
    end
    subgraph BAI2["BÀI 2 — Platform (owner B · C · D) · K8s"]
        direction LR
        IN["Poller Ingestion · HPA/KEDA<br/>quality gate · raw zone · bronze"] --> K["Kafka transfers.v1 · 12 partitions<br/>key=address (nội bộ Bài 2)"]
        K --> SP["Spark Structured Streaming<br/>Alert + NetFlow, exactly-once"]
        SP --> LH["Delta Lakehouse<br/>silver → gold"]
        LH --> SB["Spark Batch<br/>validation · alpha · tuning"]
        SB --> SV["Postgres + Streamlit"]
    end
    MS -.->|"Data API v1 (HTTP)"| IN
```

Biên giới duy nhất giữa hai bài là **Data API v1** — HTTP API tự định nghĩa do Bài 1 phục vụ (chi tiết: `boundary-contract.md` v2.0). Bài 2 không biết phía sau API là mock hay Etherscan thật — đường code ingestion giống hệt production.

## 3. Kiến trúc chi tiết Bài 2

```mermaid
flowchart TB
    IN["Poller Ingestion — Deployment · HPA/KEDA<br/>quality gate · raw zone · bronze<br/>produce key = address"] --> K["Kafka transfers.v1 · 12 partitions<br/>= trần parallelism (+ transfers.v1.dlq)"]
    K --> SS["SparkApplication — spark-operator, cluster mode<br/>Structured Streaming: checkpoint + foreachBatch idempotent<br/>dynamic allocation min 1 / max 3 executors<br/>+ graceful decommission · maxOffsetsPerTrigger"]
    SS --> A1["Alert Job — Whale-to-Exchange<br/>From=FUND_MM ∧ To=CEX ∧ ≥$1M<br/>loại chuyển nội bộ cùng entity"]
    SS --> A2["NetFlow Job — cửa sổ trượt<br/>Δt=10p, bước 1p, per entity, event-time"]
    LR["Label Registry<br/>eth-labels → FUND_MM/CEX/OTHER<br/>'Binance 14'→'Binance'"] -. enrich .-> SS
    A1 --> LH["Delta Lakehouse trên MinIO<br/>bronze(immut) → silver → gold<br/>partition theo ngày · zstd"]
    A2 --> LH
    LH --> SB["PySpark Batch: validation · alpha analysis<br/>sweep ngưỡng · benchmark tuning (AQE/CBO)"]
    LH --> HC["Hot/Cold: Postgres 30 ngày (hot)<br/>Parquet MinIO (cold)"]
    SB --> PG[(Postgres serving)]
    HC --> PG
    PG --> UI["Streamlit Dashboard<br/>alert feed · NetFlow chart · replay control"]
    SS & SB -. "checkpoint / state" .-> CPT[(Checkpoint dirs trên MinIO)]
    BR["Bronze Delta (immutable)"] -. "replay khi tụt hậu quá retention / rebuild" .-> IN
    LAG["Consumer lag (Grafana · KEDA)"] -. "tín hiệu scale: HPA poller · dynamic allocation executors" .-> SS
```

### Vận hành (K8s + Observability)

- Cluster: **kind/k3d single-node**; stateful (Kafka, MinIO, Postgres) qua **Helm charts (Bitnami)**, pin chart version.
- App: **Deployment (poller ingestion — stateless)** + **`SparkApplication` qua spark-operator (stream/batch jobs — cluster mode: driver + executor pods)**, ConfigMap/Secrets, liveness/readiness probes, resource requests/limits. Bài 1 chạy ngoài cluster không Docker: backfill CLI + mock Data API server (uvicorn); poller trong cluster trỏ API_BASE_URL về host (k3d `host.k3d.internal` / CoreDNS rewrite — chốt ở T2.1).
- **Scaling model (AD7 — hướng production):** HPA/KEDA chỉ cho tầng **stateless** — poller ingestion (tín hiệu: CPU + Kafka lag). Job streaming stateful **không scale theo replica** (một query = một checkpoint; hai process không cùng sở hữu một checkpoint) mà scale bằng cơ chế Spark native:
  - **Dynamic allocation**: `spark.dynamicAllocation.enabled=true`, `spark.dynamicAllocation.shuffleTracking.enabled=true` (K8s không có external shuffle service), `minExecutors=1`, `maxExecutors=3` (ceiling do single-node).
  - **Graceful decommission** để thu hồi executor đang giữ state store: `spark.kubernetes.executor.decommissionEnabled=true`, `spark.storage.decommission.enabled=true`, `spark.storage.decommission.streamingBlocks.enabled=true`.
  - Trần parallelism = **số partition `transfers.v1` = 12** — chốt trước lần chạy production đầu (không đổi sau khi có checkpoint dữ liệu thật); poller produce **`key = address`**.
  - **Backpressure**: `maxOffsetsPerTrigger` giới hạn kích thước micro-batch; phần dư thể hiện là consumer lag — tín hiệu scale chung (dynamic allocation phản ứng qua scheduler backlog; KEDA scale poller).
- Load test qua replay `--loop --speed 100x`; chứng minh scale bằng số đo trên Grafana/Spark UI: poller replicas ↑, executor count ↑, consumer lag hồi phục sau load, không OOM.
- Observability: **kube-prometheus-stack** (metrics: consumer lag, throughput, alert count, job duration) + **Loki** (log aggregation) + Grafana dashboards + alert rules (→ Telegram/email).
- Security: RBAC, K8s Secrets, MinIO bucket policy + SSE, TLS in-transit, audit log (bảng + Kafka audit topic).
- Fault tolerance: Kafka replication factor, Delta time travel, PVC backup/restore drill, pod-kill drill (tầng app: kill giữa chừng → restart từ checkpoint, không mất không trùng).

## 4. Đường dữ liệu nghiệp vụ (tóm tắt từ BUSINESS.md)

1. **Whale-to-Exchange Alert (event-level):** `EntityType(from)=FUND_MM ∧ EntityType(to)=CEX ∧ value_usd ≥ V_threshold ($1M)` → Critical Dump Alert; chuyển nội bộ cùng entity bị loại.
2. **NetFlow Windowing (aggregated):** `NetFlow(E,W) = Inflow(E,W) − Outflow(E,W)` trên cửa sổ trượt 10 phút/bước 1 phút per entity; âm lớn = phân phối, dương lớn = tích lũy.
3. Alpha analysis (Spark batch): nối alert/NetFlow với chuỗi giá, đo hit-rate so với baseline — output demo của tầng batch.

## 5. Mapping 11 yêu cầu rubric → artifact

| # | Yêu cầu | Artifact |
|---|---|---|
| 1 | Data Ingestion | Bài 2: poller Data API + RPC + synthetic seed, quality gate, DLQ, late-arriving policy, raw zone + bronze immutable = versioning |
| 2 | Spark batch | `spark-jobs/`: validation + alpha; doc benchmark trước/sau: partition tuning, broadcast join, cache, AQE, executor memory, `ANALYZE`→CBO |
| 3 | Stream Processing | Structured Streaming: exactly-once (checkpoint + idempotent foreachBatch), event-time windowing, managed state, recovery drill |
| 4 | Data Storage | Delta medallion, partition `date`, snappy vs zstd benchmark, hot/cold policy |
| 5 | System Integration | K8s DNS service discovery, Services/load balancing, retry + circuit breaker quanh nguồn ngoài, structured errors + DLQ |
| 6 | Performance | Spark UI profiling, Redis cache query nóng dashboard, resource requests/limits, bài đo bottleneck theo tầng |
| 7 | Monitoring & Debugging | Prometheus metrics (kèm **kafka-exporter/JMX cho consumer lag**), Grafana dashboards, Loki logs, alert rules, 1 bài post-mortem RCA từ failure tiêm có chủ đích |
| 8 | Scaling | Load test 10x/100x → **HPA trên poller (stateless) + dynamic allocation executors Spark** (AD7, đo trên Grafana); doc resource planning + ước lượng cost cloud |
| 9 | Data Quality & Testing | pytest unit/integration, synthetic ground-truth suite, determinism test, GE validation trong CI, perf test |
| 10 | Security & Governance | RBAC, Secrets, MinIO policy + SSE, TLS, audit log, compliance doc (dữ liệu public, không PII) |
| 11 | Fault Tolerance | Kafka replication, Delta time travel, checkpoint recovery, probes, backup/restore drill, DR runbook |

## 6. Stack (pin version trong tuần 1 — INFRA FREEZE sau tuần 2)

| Lớp | Công nghệ |
|---|---|
| Ngôn ngữ | Python 3.12 · pytest · pydantic (schema v1) · httpx + tenacity · FastAPI + uvicorn (mock server Bài 1) |
| Messaging | Apache Kafka (Bitnami Helm) |
| Compute | Spark 3.5 (Structured Streaming + PySpark) · Java 17 |
| Storage | Delta Lake · MinIO (S3) · Postgres (serving) |
| Chất lượng | Great Expectations · synthetic generator |
| Platform | Kubernetes kind/k3d · Helm · HPA/KEDA (poller) · spark-operator (Spark jobs) |
| Observability | kube-prometheus-stack · Loki · Grafana · kafka-exporter/JMX (consumer lag) |
| Serving | Streamlit |

## 7. Phân công & lịch

Xem `tasks/plan.md` (chi tiết task, acceptance criteria) và `tasks/todo.md` (checklist chạy hàng ngày).

## 8. Not Doing

Multi-chain · Telegram trading bot · behavioral whale discovery / wallet clustering tự động · ML trên tín hiệu · API dữ liệu trả phí · K8s multi-node HA thật (HA chỉ ở mức config) · nâng cấp version giữa chừng (infra freeze).
