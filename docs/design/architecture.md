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
    subgraph BAI1["BÀI 1 — Data Simulator (owner A)"]
        direction LR
        SC["EtherscanSource · RpcSource · SyntheticSource"] --> QG["Quality Gate<br/>validate · dedup · quarantine"]
        QG --> BR[(Bronze store<br/>Delta/Parquet — immutable)]
        BR --> RS["ReplaySource<br/>1x / 10x / 100x"]
    end
    subgraph BAI2["BÀI 2 — Platform (owner B · C · D)"]
        direction LR
        SP["Spark Structured Streaming<br/>Alert + NetFlow, exactly-once"] --> LH["Delta Lakehouse<br/>silver → gold"]
        LH --> SB["Spark Batch<br/>validation · alpha · tuning"]
        SB --> SV["Postgres + Streamlit"]
    end
    RS -->|"Kafka: transfers.v1"| SP
```

Biên giới duy nhất giữa hai bài là **Kafka topic `transfers.v1`** (chi tiết: `boundary-contract.md`). Bài 2 không biết nguồn phía sau là gì.

## 3. Kiến trúc chi tiết Bài 2

```mermaid
flowchart TB
    K["Kafka transfers.v1"] --> SS["Spark Structured Streaming<br/>(checkpoint + foreachBatch idempotent)"]
    SS --> A1["Alert Job — Whale-to-Exchange<br/>From=FUND_MM ∧ To=CEX ∧ ≥$1M<br/>loại chuyển nội bộ cùng entity"]
    SS --> A2["NetFlow Job — cửa sổ trượt<br/>Δt=10p, bước 1p, per entity, event-time"]
    LR["Label Registry<br/>eth-labels → FUND_MM/CEX/OTHER<br/+'Binance 14'→'Binance'"] -. enrich .-> SS
    A1 --> LH["Delta Lakehouse trên MinIO<br/>bronze(immut) → silver → gold<br/>partition theo ngày · zstd"]
    A2 --> LH
    LH --> SB["PySpark Batch: validation · alpha analysis<br/>sweep ngưỡng · benchmark tuning (AQE/CBO)"]
    LH --> HC["Hot/Cold: Postgres 30 ngày (hot)<br/>Parquet MinIO (cold)"]
    SB --> PG[(Postgres serving)]
    HC --> PG
    PG --> UI["Streamlit Dashboard<br/>alert feed · NetFlow chart · replay control"]
    SS & SB -. "checkpoint / state" .-> CPT[(Checkpoint dirs trên MinIO)]
```

### Vận hành (K8s + Observability)

- Cluster: **kind/k3d single-node**; stateful (Kafka, MinIO, Postgres) qua **Helm charts (Bitnami)**, pin chart version.
- App: Deployment (stream jobs), CronJob (backfill/incremental), ConfigMap/Secrets, liveness/readiness probes, resource requests/limits.
- **HPA** trên stream consumer + load test qua replay `--loop --speed 100x`.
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
| 1 | Data Ingestion | Bài 1: 3 nguồn qua `IngestSource`, quality gate, DLQ, late-arriving policy, bronze immutable = versioning |
| 2 | Spark batch | `spark-jobs/`: validation + alpha; doc benchmark trước/sau: partition tuning, broadcast join, cache, AQE, executor memory, `ANALYZE`→CBO |
| 3 | Stream Processing | Structured Streaming: exactly-once (checkpoint + idempotent foreachBatch), event-time windowing, managed state, recovery drill |
| 4 | Data Storage | Delta medallion, partition `date`, snappy vs zstd benchmark, hot/cold policy |
| 5 | System Integration | K8s DNS service discovery, Services/load balancing, retry + circuit breaker quanh nguồn ngoài, structured errors + DLQ |
| 6 | Performance | Spark UI profiling, Redis cache query nóng dashboard, resource requests/limits, bài đo bottleneck theo tầng |
| 7 | Monitoring & Debugging | Prometheus metrics, Grafana dashboards, Loki logs, alert rules, 1 bài post-mortem RCA từ failure tiêm có chủ đích |
| 8 | Scaling | Load test 10x/100x → HPA autoscale thật; doc resource planning + ước lượng cost cloud |
| 9 | Data Quality & Testing | pytest unit/integration, synthetic ground-truth suite, determinism test, GE validation trong CI, perf test |
| 10 | Security & Governance | RBAC, Secrets, MinIO policy + SSE, TLS, audit log, compliance doc (dữ liệu public, không PII) |
| 11 | Fault Tolerance | Kafka replication, Delta time travel, checkpoint recovery, probes, backup/restore drill, DR runbook |

## 6. Stack (pin version trong tuần 1 — INFRA FREEZE sau tuần 2)

| Lớp | Công nghệ |
|---|---|
| Ngôn ngữ | Python 3.12 · pytest · pydantic (schema v1) · httpx + tenacity |
| Messaging | Apache Kafka (Bitnami Helm) |
| Compute | Spark 3.5 (Structured Streaming + PySpark) · Java 17 |
| Storage | Delta Lake · MinIO (S3) · Postgres (serving) |
| Chất lượng | Great Expectations · synthetic generator |
| Platform | Kubernetes kind/k3d · Helm · HPA |
| Observability | kube-prometheus-stack · Loki · Grafana |
| Serving | Streamlit |

## 7. Phân công & lịch

Xem `tasks/plan.md` (chi tiết task, acceptance criteria) và `tasks/todo.md` (checklist chạy hàng ngày).

## 8. Not Doing

Multi-chain · Telegram trading bot · behavioral whale discovery / wallet clustering tự động · ML trên tín hiệu · API dữ liệu trả phí · K8s multi-node HA thật (HA chỉ ở mức config) · nâng cấp version giữa chừng (infra freeze).
