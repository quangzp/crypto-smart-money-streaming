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
- App: **Deployment (poller ingestion — stateless)** + **`SparkApplication` qua spark-operator (stream/batch jobs — cluster mode: driver + executor pods)**, ConfigMap/Secrets, liveness/readiness probes, resource requests/limits. Bài 1 chạy ngoài cluster không Docker: backfill CLI + mock Data API server (uvicorn); poller trong cluster trỏ API_BASE_URL về host qua **`host.docker.internal`** (chốt T2.1 — Docker Desktop resolve từ pod; chi tiết D1 trong `docs/design/ingestion.md`).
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

---

## 9. Phụ lục cập nhật 2026-10-05 — Năng lực hệ thống, SLO, Load Profiles

> **Ngày cập nhật:** 05/10/2026.
> **Lý do:** (1) nghiên cứu case production thực tế — Uber (Kappa+/backfill), Twitter (nghiệm thu bằng % khớp stream-vs-batch), Netflix (side inputs), Glassnode/CryptoQuant (netflow methodology, restatement), Whale Alert (anti-pattern alert sai), Nansen/Arkham (label confidence), fraud-detection production (ING, PayPal, Kakao Games — pattern batch baseline → broadcast vào stream); (2) định hướng trình bày cho bài tập bigdata: **nghiệp vụ = workload generator, nền tảng = đóng góp chính**. Không đổi stack, không đổi biên giới Data API v1, không đổi 3 bài toán nghiệp vụ (xem phụ lục mục 7 BUSINESS.md cùng ngày). Phần này bổ sung kế hoạch kỹ thuật.

### 9.1. Nguyên tắc trình bày: hệ thống là nhân vật chính

- Mỗi chương báo cáo mở bằng **requirement hệ thống** (SLO), đóng bằng số đo; nghiệp vụ chỉ xuất hiện giữa chương như test case.
- Mọi chart Grafana gắn **nhãn kép**: trục là metric hệ thống (lag, latency, executor count), annotation là sự kiện nghiệp vụ ("Wintermute burst", "late-data wave").
- Đặt tên module theo năng lực (`stream/`, `reconciliation/`), không theo domain (`whale-detection/`). Domain chỉ nằm ở rule config và gold table.

### 9.2. Workstream kỹ thuật: 3 nghiệp vụ + 4 cơ chế chất lượng

| # | Workstream | Tầng | Năng lực hệ thống mua | Rubric | Owner | Ưu tiên |
|---|---|---|---|---|---|---|
| 1 | Whale-to-Exchange Alert (gốc) | Stream | Low-latency exactly-once detection — baseline đo mọi thứ khác | #3, #6 | C | P0 |
| 2 | NetFlow Windowing (gốc) | Stream | Stateful event-time windowing + watermark, managed state | #3 | C | P0 |
| 3 | Signal Lifecycle `provisional→final` ⭐ | Stream+Batch+Serving | Reconciliation 2 pipeline độc lập, MERGE idempotent, late-data policy, **bằng chứng correctness** | #1, #9, #11 | B+D | **P0 — điểm lambda** |
| 4 | Adaptive threshold (z-score baseline) ⭐ | Batch→Stream | Batch nuôi stream: gold baseline broadcast join; benchmark broadcast vs shuffle | #2, #6, #9 | C+D | **P0 — điểm lambda** |
| 5 | Multi-hop dump detection + confidence ⭐ | Stream | Sessionization stateful (`flatMapGroupsWithState`), DLQ có việc thật | #3, #9 | C | P1 |
| 6 | Holdings snapshot + exposure % ⭐ | Batch+Serving | Full reprocessing master dataset, Delta time travel, benchmark partition/zstd | #2, #4, #11 | D | P1 |
| 7 | Token NetFlow index + percentile + leaderboard ⭐ | Batch+Serving | Gold aggregation, hot/cold split, Redis cache có việc thật | #4, #6 | D | P2 |

⭐ = bổ sung so với thiết kế gốc. Bài 3 + 4 + 6 là bộ ba khiến kiến trúc **phải là lambda** (batch view chính xác-trễ + speed view nhanh-có-thể-sai + serving merge — đúng định nghĩa Marz & Warren).

**Thứ tự cắt nếu kẹt tiến độ:** 7 → 5 → 6. Tuyệt đối giữ 3 và 4.

**Byproduct miễn phí** (nhắc trong demo, không tính scope): dormant-whale flag (từ bài 6), Exchange Whale Ratio top-10 (từ bài 2), whale cost-basis `cumsum(price×vol)/cumsum(vol)` (từ bronze, bổ trợ alpha).

### 9.3. SLO của nền tảng (hệ thống hứa bằng số)

| SLO | Mục tiêu | Đo ở đâu |
|---|---|---|
| E2E alert latency (event → dashboard) | p95 < 30s @ replay 100x | Prometheus theo stage |
| NetFlow freshness (window đóng → serving) | p95 < 60s | Grafana |
| Correctness | 0 duplicate / 0 mất qua pod-kill drill; `% provisional == final ≥ 95%` | Audit log + reliability score |
| Throughput ceiling | max msg/s trước khi lag không hồi phục | Load test |
| Recovery time (kill executor/broker giữa burst) | < 2 min, checkpoint khớp | Drill + Spark UI |
| Elastic response | executor 1→3, poller replica ↑, lag hồi phục < 5 min sau burst | Grafana |

Chi tiết đo lường sẽ tách thành `docs/design/slo.md` khi triển khai (T2).

### 9.4. Load Profiles — "Market Event Day" (1 kịch bản replay duy nhất)

Nghiệp vụ thiết kế hình dạng tải để test hệ thống, map thẳng vào 4 kịch bản seed có sẵn:

| Giai đoạn | Kịch bản seed | Test năng lực hệ thống |
|---|---|---|
| Steady state | Chuyển nền đều | Baseline latency SLO |
| Flash dump burst (10x / 2 phút) | Nhiều quỹ xả cùng lúc | HPA/KEDA poller, dynamic allocation, backpressure `maxOffsetsPerTrigger` |
| Late-data wave (trễ 15–40 phút) | Sự kiện trễ do pace Etherscan | Watermark, event-time windowing, reconciliation |
| Poison records | Schema lỗi, trùng `tx_hash` | Quality gate, DLQ + auto-replay |
| Chaos drill | Kill executor/broker giữa burst | Exactly-once checkpoint, RTO < 2 min |
| Nightly batch | Đối soát cuối ngày | Final rebuild, reliability % |

Sẽ tách thành `docs/design/load-profiles.md` khi triển khai (T3).

### 9.5. Ma trận bằng chứng định lượng theo rubric

| # | Bằng chứng cần có |
|---|---|
| 1 | Dup rate sau quality gate ≈ 0%; late-data % xử lý đúng event-time; DLQ count + auto-replay |
| 2 | Bảng benchmark AQE on/off, broadcast vs shuffle, zstd vs snappy |
| 3 | Pod-kill drill: input count == output count; checkpoint restore time |
| 4 | Kích thước/query time bronze→gold; hot/cold hit rate |
| 5 | Circuit breaker mở khi mock API chết → poller sống; retry p95 |
| 6 | Latency breakdown theo tầng; Redis hit % (before/after) |
| 7 | RCA post-mortem có timeline từ Grafana/Loki |
| 8 | Đồ thị burst: replicas/executors ↑, lag hồi phục < 5 min |
| 9 | GE suite trong CI; determinism test; reliability % speed-vs-batch |
| 10 | Audit log truy vết được; secret không nằm trong image |
| 11 | RTO/RPO đo được mỗi drill; demo time-travel rebuild |

### 9.6. Mở rộng mục Not Doing (theo nghiên cứu 2026-10-05)

Bổ sung vào danh sách mục 8: stablecoin mint/burn monitoring (cần nguồn ngoài `transfers.v1`, phá biên giới Data API v1) · mempool surveillance kiểu Blocknative (cần node/websocket nguồn) · TimescaleDB (Postgres partition + Delta gold đủ ở scale này) · ML scoring / feature store (z-score baseline đã chiếm 80% giá trị "ML nhẹ" mà không cần model serving infra).
