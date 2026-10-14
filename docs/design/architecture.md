# Smart Money Data Platform — Kiến trúc

> Domain nghiệp vụ: xem `BUSINESS.md` (Whale-to-Exchange Detection + NetFlow Windowing).
> Hợp đồng giữa hai bài con: xem `boundary-contract.md`.
> Hướng chọn: xem `docs/ideas/smart-money-data-platform.md`.
> **Cập nhật 2026-10-14 (đã duyệt):** tách đường nóng / đường lake (AD9), label registry tách khỏi seed list (AD10), Data API v3 theo khoảng block — lý do + ngân sách độ trễ + kiến trúc tham chiếu production: §10. Sơ đồ §2–§4 đã vẽ lại theo bản này.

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
        IN["Poller theo khoảng block<br/>quality gate → chỉ ghi Kafka"] --> K["Kafka transfers.v1 · 12 partitions"]
        K --> SP["Spark Structured Streaming<br/>Alert + NetFlow (đường nóng)"]
        SP --> SV["Postgres + alerts.v1<br/>→ Streamlit / Telegram"]
        K --> LH["Delta Lakehouse<br/>bronze → silver → gold"]
        LH --> SB["Spark Batch<br/>đối soát · nhãn · baseline · alpha"]
        SB --> SV
        SB -.->|"nhãn + baseline"| SP
    end
    MS -.->|"Data API v3 (HTTP)"| IN
```

Biên giới duy nhất giữa hai bài là **Data API v3** — HTTP API tự định nghĩa do Bài 1 phục vụ, trả transfer **theo khoảng block** (chi tiết: `boundary-contract.md` v3.0). Bài 2 không biết phía sau API là mock hay nguồn thật — đường code ingestion giống hệt production (`eth_getLogs`/`newHeads`).

## 3. Kiến trúc chi tiết Bài 2

Hai đường chạy **song song** từ Kafka (AD9): **đường NHANH** (`provisional`, mục tiêu p95 ≤ 20–30s) không bao giờ đi qua lakehouse; **đường CHÍNH XÁC** (`final`) đi medallion bronze → silver → gold, đối soát và nuôi stream bằng bảng tham chiếu (AD10). Khối ⑥ (bài toán 3 — alpha) **làm sau khi bài 1 và 2 xong** (Phase 4, T4.6/T4.7).

```mermaid
flowchart LR
    subgraph SRC["① Nguồn"]
        ONC["Dữ liệu on-chain<br/><i>Etherscan V2 → SQLite<br/>Simulator: FastAPI · Data API v3</i>"]
        PRICE["Giá thị trường<br/><i>CoinGecko API</i>"]
    end

    subgraph ING["② Thu thập"]
        PO["Poller<br/>kiểm tra hợp lệ + gắn giá<br/><i>Python · httpx · pydantic</i>"]
        DLQ["Hàng lỗi (DLQ)<br/>kèm lý do<br/><i>Kafka transfers.v1.dlq</i>"]
        PI["⑥ Thu chuỗi giá<br/>theo phút/giờ<br/><i>Python job định kỳ</i>"]
    end

    Q["③ Hàng đợi sự kiện<br/><i>Apache Kafka 4.0<br/>transfers.v1 · 12 partition</i>"]

    subgraph FAST["④a Đường NHANH — vài giây · provisional"]
        SS["Xử lý luồng<br/>Cảnh báo + NetFlow<br/><i>Spark Structured Streaming 3.5<br/>broadcast join</i>"]
        CFG["Cấu hình ngưỡng<br/><i>config/gold.yaml</i>"]
    end

    subgraph SLOW["④b Đường CHÍNH XÁC — định kỳ · final"]
        direction LR
        BRW["Ghi thô<br/><i>Python consumer · delta-rs</i>"]
        BR[("🥉 BRONZE<br/>giao dịch thô<br/>append-only · có thể trùng<br/><i>Delta Lake · MinIO</i>")]
        SLJ["Làm sạch<br/>kiểm tra + loại trùng<br/><i>Spark Structured Streaming<br/>Delta source · MERGE</i>"]
        SL[("🥈 SILVER<br/>giao dịch sạch<br/>không trùng<br/><i>Delta Lake · MinIO</i>")]
        QR[("Quarantine<br/>bản ghi hỏng<br/><i>Delta Lake · MinIO</i>")]
        SB["Tính lại chính xác<br/><i>PySpark 3.5 batch<br/>Great Expectations</i>"]

        subgraph GOLD["🥇 GOLD — Delta Lake · MinIO"]
            GF[("Kết quả final<br/>alerts · netflow")]
            GR[("Bảng tham chiếu<br/>nhãn ví + deposit address (SCD2)<br/>baseline z-score")]
            GP[("⑥ Bảng giá<br/>theo phút/giờ")]
            GA[("⑥ Phân tích alpha<br/>hit-rate · sweep ngưỡng")]
        end
    end

    subgraph OUT["⑤ Kết quả"]
        SV[("Kho phục vụ<br/>provisional + final + alpha<br/><i>PostgreSQL 17</i>")]
        AT["Luồng cảnh báo<br/><i>Kafka alerts.v1</i>"]
        DP["Dispatcher<br/><i>Python consumer</i>"]
        UI["Dashboard<br/>cảnh báo · NetFlow · độ tin cậy tín hiệu<br/><i>Streamlit</i>"]
        TG["Telegram<br/>(đẩy chủ động)<br/><i>Telegram Bot API</i>"]
        RP["⑥ Báo cáo alpha<br/><i>CSV + markdown</i>"]
        TEAM(["Team duyệt ngưỡng"])
    end

    subgraph PLAT["Nền tảng (xuyên suốt)"]
        direction LR
        DEP["Triển khai<br/><i>docker compose (tuần 4–6)<br/>→ Kubernetes kind + Helm (Phase 4)</i>"]
        OBS["Giám sát — tích hợp cuối cùng, sau K8s<br/><i>Prometheus · Grafana · kafka-exporter · Loki</i>"]
    end

    ONC --> PO
    PRICE -- "giá theo ngày<br/>(tính value_usd)" --> PO
    PRICE -- "chuỗi giá chi tiết" --> PI
    PI --> GP
    PO -- "giao dịch hợp lệ" --> Q
    PO -- "bản ghi lỗi" --> DLQ

    Q -- "giao dịch mới<br/>mỗi micro-batch" --> SS
    Q -- "song song,<br/>độc lập" --> BRW

    BRW --> BR
    BR -- "đọc tăng dần" --> SLJ
    SLJ -- "hợp lệ" --> SL
    SLJ -- "hỏng" --> QR
    SL --> SB

    SB -- "tính lại" --> GF
    SB -- "tính từ lịch sử" --> GR
    GF -- "cảnh báo final" --> GA
    GP -- "giá sau cảnh báo" --> GA

    SS -- "provisional" --> SV
    SS -- "cảnh báo" --> AT
    AT --> DP
    DP --> TG
    SV --> UI

    GF -- "final / retracted<br/>(ghi đè)" --> SV
    GR -. "nạp lại 10–15 phút/lần<br/>(KHÔNG phải giao dịch)" .-> SS

    GA -- "hit-rate tổng hợp" --> SV
    GA -- "xuất" --> RP
    RP --> TEAM
    TEAM -. "chọn ngưỡng mới" .-> CFG
    CFG -. "đọc khi khởi động / nạp lại" .-> SS
```

Ghi chú (cập nhật 2026-10-14):
- **Medallion thật:** bronze do consumer ghi từ Kafka (thô, append-only, có thể trùng); **silver suy ra từ bronze** (Spark Structured Streaming đọc bronze bằng Delta source, kiểm tra + MERGE `dedup_key`, bản hỏng → quarantine) — dựng lại silver = xóa checkpoint, chạy lại trên bronze, **không phụ thuộc retention Kafka**. Trước đây silver đọc thẳng Kafka (T2.3) → không có lineage bronze → silver.
- **Stream không ghi gold.** Gold chỉ chứa kết quả `final` do batch tạo + bảng tham chiếu + phân tích; bản `provisional` chỉ nằm ở kho phục vụ → ranh giới nhanh / chính xác rõ ràng.
- **Stream chỉ đọc gold ở bảng tham chiếu** (nhãn + baseline): driver đọc lúc khởi động và làm mới định kỳ (10–15 phút hoặc khi version Delta đổi), broadcast xuống executor. **Không dùng stream-static join** (Delta đọc lại bảng tĩnh mỗi micro-batch).
- **Batch không nằm trên đường nóng:** batch chết → stream dùng bản nhãn/baseline gần nhất; alert vẫn ra đúng SLO.
- **⑥ = bài toán 3 (alpha)** — giữ trong kiến trúc, triển khai **sau khi bài 1 và 2 xong** (T4.6 thu chuỗi giá, T4.7 alpha + sweep + phản hồi ngưỡng).
- **Checkpoint/state** của các stream trên MinIO. Scaling/HPA (AD7): xem mục Vận hành.

### Vận hành (K8s + Observability)

> **Lộ trình môi trường (cập nhật 2026-10-14):** thứ tự tích hợp = **luồng dữ liệu (local) → K8s → observability**.
> - Tuần 4–6: **local** — docker compose (Kafka/MinIO/Postgres) + ứng dụng trên host (`docs/design/local-run.md`, pin `versions.md` §7); quan sát bằng log, Spark UI, `curl /metrics`.
> - Phase 4 (tuần 7–8): **K8s** (T4.0a/T4.0b) — manifest CP1 khôi phục từ commit `9dffb0f`, chỉ đổi cấu hình (bảng khác biệt `local-run.md` §6), không đổi logic.
> - Cuối cùng, sau K8s: **observability** (T4.8) — kube-prometheus-stack + Loki + kafka-exporter + dashboard (cấu hình khôi phục từ `9dffb0f`/`35ab93e`).
>
> Mục này mô tả **đích cuối** trên K8s.

- Cluster: **kind/k3d single-node**; stateful (Kafka, MinIO, Postgres) qua **Helm charts (Bitnami)**, pin chart version.
- App: **Deployment (poller ingestion — stateless)** + **`SparkApplication` qua spark-operator (stream/batch jobs — cluster mode: driver + executor pods)**, ConfigMap/Secrets, liveness/readiness probes, resource requests/limits. Bài 1 chạy ngoài cluster không Docker: backfill CLI + mock Data API server (uvicorn); poller trong cluster trỏ API_BASE_URL về host qua **`host.docker.internal`** (chốt T2.1 — Docker Desktop resolve từ pod; chi tiết D1 trong `docs/design/ingestion.md`).
- **Scaling model (AD7 — hướng production; cập nhật 2026-10-14):** HPA/KEDA chỉ cho tầng **stateless** — ~~poller ingestion~~ **consumer ghi bronze** (Kafka consumer group, tín hiệu: Kafka lag, trần 12 replica = 12 partition). Poller theo block giữ **1 con trỏ** nên chạy 1 replica (scale ngang = chia dải block, chỉ làm khi đo thấy poller là nút thắt). Job streaming stateful **không scale theo replica** (một query = một checkpoint; hai process không cùng sở hữu một checkpoint) mà scale bằng cơ chế Spark native:
  - **Dynamic allocation**: `spark.dynamicAllocation.enabled=true`, `spark.dynamicAllocation.shuffleTracking.enabled=true` (K8s không có external shuffle service), `minExecutors=1`, `maxExecutors=3` (ceiling do single-node).
  - **Graceful decommission** để thu hồi executor đang giữ state store: `spark.kubernetes.executor.decommissionEnabled=true`, `spark.storage.decommission.enabled=true`, `spark.storage.decommission.streamingBlocks.enabled=true`.
  - Trần parallelism = **số partition `transfers.v1` = 12** — chốt trước lần chạy production đầu (không đổi sau khi có checkpoint dữ liệu thật). Key: ~~`address`~~ — ingest theo block fetch mỗi transfer đúng 1 lần nên key không còn phục vụ dedup; dùng **`from_address`** (giữ thứ tự theo ví gửi cho multi-hop WS5).
  - **Backpressure**: `maxOffsetsPerTrigger` giới hạn kích thước micro-batch; phần dư thể hiện là consumer lag — tín hiệu scale chung (dynamic allocation phản ứng qua scheduler backlog; KEDA scale consumer bronze).
- Load test qua replay `loop` + `speed 100x` — loop có **replay epoch** (contract v3 §5.2) nên mỗi vòng là event mới, đường nghiệp vụ chịu tải thật; chứng minh scale bằng số đo trên Grafana/Spark UI: consumer bronze replicas ↑, executor count ↑, consumer lag hồi phục sau load, độ trễ alert vẫn trong SLO, không OOM.
- Observability (**tích hợp cuối cùng, sau K8s — T4.8**): **kube-prometheus-stack** (metrics: consumer lag, throughput, alert count, job duration, độ trễ theo chặng) + **Loki** (log aggregation) + Grafana dashboards + alert rules (→ Telegram/email, T4.4). Ứng dụng đã expose metrics từ trước (poller `/metrics`, mốc thời gian theo chặng T3.7) nên T4.8 chỉ là gắn hạ tầng scrape/hiển thị, không sửa code.
- Security: RBAC, K8s Secrets, MinIO bucket policy + SSE, TLS in-transit, audit log (bảng + Kafka audit topic).
- Fault tolerance: Kafka replication factor, Delta time travel, PVC backup/restore drill, pod-kill drill (tầng app: kill giữa chừng → restart từ checkpoint, không mất không trùng).

## 4. Đường dữ liệu nghiệp vụ (tóm tắt từ BUSINESS.md)

Nghiệp vụ không đổi (BUSINESS.md); dưới đây là **đường dữ liệu** của từng bài toán sau AD9/AD10.

1. **Whale-to-Exchange Alert (event-level):** `EntityType(from)=FUND_MM ∧ EntityType(to)=CEX ∧ value_usd ≥ V_threshold ($1M)` → Critical Dump Alert; chuyển nội bộ cùng entity bị loại.
   - Đường: Kafka → stream (lọc stateless + enrich broadcast + dedup có watermark) → Postgres `provisional` + `alerts.v1` → dispatcher → người dùng. Batch đối soát → `final`/`retracted`.
   - `EntityType = CEX` gồm cả **deposit address** do batch suy ra (đúng định nghĩa "Hot/Deposit Wallets" BUSINESS §2.1) — trên data thật 0 giao dịch quỹ nạp thẳng hot wallet, dòng tiền đi qua ví nạp.
2. **NetFlow Windowing (aggregated):** `NetFlow(E,W) = Inflow(E,W) − Outflow(E,W)` trên cửa sổ trượt 10 phút/bước 1 phút per entity; âm lớn = phân phối, dương lớn = tích lũy.
   - Đường: Kafka → stream (window event-time, output mode **update**) → Postgres `provisional` mỗi bước 1 phút; batch tính lại `final` khi đủ dữ liệu trễ. Ingest theo block ⇒ event đến đúng thứ tự, watermark nhỏ.
3. **Alpha analysis (Spark batch) — làm sau khi bài 1 và 2 xong (Phase 4):** nối alert `final` với chuỗi giá, đo hit-rate so với baseline ngẫu nhiên + sweep ngưỡng (tĩnh vs z-score) — chỉ đi đường chính xác.
   - Đường: job thu giá → bảng giá theo phút/giờ (gold) ┐ + gold alerts `final` → batch alpha → (a) hit-rate tổng hợp vào kho phục vụ → dashboard "độ tin cậy tín hiệu"; (b) báo cáo CSV + markdown → team duyệt → `config/gold.yaml` → stream nạp lại ngưỡng.
   - Vì sao làm sau: cần đủ alert thật để thống kê (phụ thuộc label registry v2), cần chuỗi giá chi tiết (giá daily ở poller chỉ đủ cho `value_usd`), và Open Question #4 (stablecoin → đo giá đồng nào).

## 5. Mapping 11 yêu cầu rubric → artifact

| # | Yêu cầu | Artifact |
|---|---|---|
| 1 | Data Ingestion | Bài 2: poller Data API v3 theo khoảng block + synthetic seed, quality gate, DLQ, late-arriving policy, raw zone + bronze immutable = versioning (consumer riêng, ngoài đường nóng) |
| 2 | Spark batch | `spark-jobs/`: validation + alpha; doc benchmark trước/sau: partition tuning, broadcast join, cache, AQE, executor memory, `ANALYZE`→CBO |
| 3 | Stream Processing | Structured Streaming: exactly-once (checkpoint + idempotent foreachBatch), event-time windowing, managed state, recovery drill |
| 4 | Data Storage | Delta medallion, partition `date`, snappy vs zstd benchmark, hot/cold policy |
| 5 | System Integration | K8s DNS service discovery, Services/load balancing, retry + circuit breaker quanh nguồn ngoài, structured errors + DLQ |
| 6 | Performance | Spark UI profiling, Redis cache query nóng dashboard, resource requests/limits, bài đo bottleneck theo tầng — **ngân sách độ trễ đường nóng đo theo chặng** (§10.3, T3.7) |
| 7 | Monitoring & Debugging | Prometheus metrics (kèm **kafka-exporter/JMX cho consumer lag**), Grafana dashboards, Loki logs, alert rules, 1 bài post-mortem RCA từ failure tiêm có chủ đích |
| 8 | Scaling | Load test 10x/100x (loop replay epoch) → **HPA trên consumer bronze (stateless) + dynamic allocation executors Spark** (AD7, đo trên Grafana); doc resource planning + ước lượng cost cloud |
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
| Platform | Tuần 4–6: docker compose local · Phase 4: Kubernetes kind/k3d · Helm · HPA/KEDA (consumer bronze) · spark-operator (Spark jobs) |
| Observability | Tích hợp cuối cùng, sau K8s (T4.8): kube-prometheus-stack · Loki · Grafana · kafka-exporter/JMX (consumer lag) — trước đó dùng log + Spark UI |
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

**Cập nhật 2026-10-14 (AD9/AD10):**
- WS1 + WS2 chạy trên **đường nóng** (đọc thẳng Kafka → Postgres/`alerts.v1`), không đọc silver.
- WS3 thêm trạng thái `retracted`; MERGE cấm hạ cấp `final → provisional`.
- WS4 + **label registry v2** là hai bảng "batch nuôi stream" (broadcast, nạp lại định kỳ).
- WS5: phần lớn giá trị multi-hop đến từ **gắn nhãn deposit address ở batch** (AD10) → alert phát ngay ở chặng đầu (quỹ → ví nạp) mà không cần state nhiều hop. Sessionization trong stream chỉ còn cho ví trung gian **chưa có nhãn** — giữ P1.

**Byproduct miễn phí** (nhắc trong demo, không tính scope): dormant-whale flag (từ bài 6), Exchange Whale Ratio top-10 (từ bài 2), whale cost-basis `cumsum(price×vol)/cumsum(vol)` (từ bronze, bổ trợ alpha).

### 9.3. SLO của nền tảng (hệ thống hứa bằng số)

| SLO | Mục tiêu | Đo ở đâu |
|---|---|---|
| E2E alert latency (event xuất hiện ở Data API → Postgres/Telegram, **thời gian thực**) | p95 < 30s @ replay 100x (ngân sách thiết kế ~15–20s, §10.3) | Prometheus histogram theo chặng (mốc trong Kafka header) |
| NetFlow freshness (window đóng → serving) | p95 < 60s | Grafana |
| Correctness | 0 duplicate / 0 mất qua pod-kill drill; `% provisional == final ≥ 95%` | Audit log + reliability score |
| Throughput ceiling | max msg/s trước khi lag không hồi phục | Load test |
| Recovery time (kill executor/broker giữa burst) | < 2 min, checkpoint khớp | Drill + Spark UI |
| Elastic response | executor 1→3, poller replica ↑, lag hồi phục < 5 min sau burst | Grafana |

Chi tiết đo lường sẽ tách thành `docs/design/slo.md` khi triển khai (T3.7). Trước khi có observability (T4.8), số đo SLO lấy từ **mốc thời gian theo chặng** ghi vào log/bảng Postgres và script tính p50/p95; T4.8 chuyển cùng số đó sang Prometheus histogram + Grafana. Lưu ý: ở 100x, 1 giây thực ≈ 20 phút event-time — SLO độ trễ **luôn đo bằng thời gian thực** từ lúc event xuất hiện ở API, không đo bằng `block_time`. Mốc thời gian theo chặng nằm ở Kafka header + metrics, **không** lưu vào gold (giữ determinism AD8).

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

---

## 10. Phụ lục cập nhật 2026-10-14 — Tách đường nóng / đường lake (AD9, AD10, contract v3)

> **Trạng thái:** đã duyệt (cả 4 owner, 2026-10-14). Task: `tasks/plan.md` T3.0, T3.0b, T3.1–T3.3d, T3.7, T4.5.
> **Không đổi:** 3 bài toán nghiệp vụ (BUSINESS.md), stack (AD6 infra freeze — không thêm hệ thống mới, chỉ thêm topic `alerts.v1` + dispatcher dạng app).

### 10.1. Vấn đề của thiết kế trước (review sau CP1)

| # | Vấn đề | Bằng chứng |
|---|---|---|
| 1 | Alert ra từ **batch sau silver/gold**, rồi qua job hot/cold mới tới Postgres → không đạt alert < 60s; ngay cả kế hoạch T3.1 cũ vẫn đi Stream → Delta → Hot/Cold → Postgres | Sơ đồ §3 cũ; T2.4 là batch chạy tay |
| 2 | Poller **kéo theo từng ví**: thời gian 1 lượt = số ví × số endpoint ÷ rate limit; mock không có rate limit nên che nút thắt | 50 ví × 2 endpoint ÷ 3 req/s ≥ 33s/lượt với Etherscan thật |
| 3 | Raw zone + bronze ghi **trên đường nóng** (trước khi coi trang là xong) | `ingest/poller.py` |
| 4 | Label registry = 50 ví seed → quỹ nạp sàn qua deposit address không bao giờ khớp rule | Data thật: stablecoin ≥$1M FUND_MM → CEX trực tiếp = **0**; FUND_MM → ví không nhãn = 3,656; 335 giao dịch (~$948M) chuyển tiếp vào ví CEX trong 24h |
| 5 | Poller quét lần lượt từng ví → event-time lệch tới cả 1 lượt quét (ở 100x: hàng chục phút) → watermark phải rất lớn | 100 block/s × 12s = 20 phút event-time mỗi giây thực |
| 6 | Cursor v1 theo block kẹt khi 1 block > `limit` (poller bỏ phần còn lại của block); sort `(block_number, log_index)` không duy nhất | Block lớn nhất 1,461 bản ghi; 74,182 nhóm trùng `(block_number, log_index)` |
| 7 | Loop replay phát lại event cũ → silver dedup hết, stream coi là trễ → load test không sinh tải nghiệp vụ | CP1: ~1.6M produced → 161,914 silver rows |

### 10.2. Quyết định

- **AD9 — Tách đường nóng / đường lake:** alert + netflow `provisional` đi Kafka → stream → Postgres/`alerts.v1` → dispatcher; lakehouse + batch chạy song song, không bao giờ nằm trên đường cảnh báo. Poller chỉ ghi Kafka; bronze do consumer riêng (đối tượng HPA).
- **AD10 — Label registry tách khỏi seed list; batch nuôi stream:** registry = eth-labels đầy đủ + deposit address suy ra bởi batch, Delta SCD2; baseline z-score (WS4). Stream nạp lại định kỳ, broadcast join.
- **Contract v3:** `/v3/transfers` theo khoảng block, cursor khóa tổng `(block_number, log_index, tx_hash)`, loop có replay epoch, `block_time` đơn điệu (`boundary-contract.md`).
- **Vòng đời tín hiệu:** `provisional → final | retracted`, cấm hạ cấp.

### 10.3. Ngân sách độ trễ đường nóng (thiết kế — đo thật ở T3.7)

| Chặng | Trước (ước lượng) | Sau (mục tiêu) |
|---|---|---|
| Nguồn → poller | 5–30s (mock), ≥33s (Etherscan thật) — tăng theo số ví | ≤ 5s, không phụ thuộc số ví |
| Poller → Kafka | + ghi raw/bronze mỗi trang | < 1s (chỉ produce) |
| Kafka → quyết định alert | micro-batch → MERGE silver (tăng theo kích thước bảng) → batch gold (chạy tay) | ≤ 5s (trigger 1–2s, lọc stateless) |
| → Serving | job hot/cold theo lịch (phút) | ≤ 2s (ghi thẳng Postgres + `alerts.v1`) |
| → Người dùng | Streamlit tự tải lại 5–30s | ≤ 5s (dispatcher push) |
| **Tổng p95** | **không giới hạn** (alert từ batch) / 1–3 phút (T3.1 cũ) | **≈ 15–20s** (SLO cam kết < 30s) |

### 10.4. Kiến trúc tham chiếu production và lý do không chọn

Một kiến trúc "production thật" kiểu Arkham/Nansen thường gồm: RPC node riêng + websocket `newHeads`/`logs` + mempool, Kafka/Redpanda, **Flink CEP**, Redis cho tra cứu nhãn, Neo4j gom cụm ví, ClickHouse, Redis Pub/Sub/RabbitMQ, API Go/Rust. Dự án **mượn ý tưởng, giữ stack**:

| Ý tưởng mượn | Hiện thực trong stack hiện tại |
|---|---|
| Ingest theo block/log | Data API v3 theo khoảng block (≈ `eth_getLogs`) |
| Alert ngay trên stream, storage song song | AD9: Spark SS đọc thẳng Kafka → Postgres + `alerts.v1` |
| Gom cụm ví offline → tra cứu online | AD10: Spark batch suy deposit address → Delta SCD2 → broadcast (không cần Neo4j/Redis) |
| Push alert | Dispatcher đọc `alerts.v1` (không cần Redis Pub/Sub/RabbitMQ) |
| `UNCONFIRMED → CONFIRMED`, rút lại khi reorg | `provisional → final \| retracted` |

| Không chọn | Lý do |
|---|---|
| Flink (thay Spark SS) | SLO 60s (cam kết 30s) đạt được với micro-batch 1–5s; Flink chỉ thắng ở dưới 1 giây. Đổi engine phá AD6 và tách đôi stack với rubric #2 (Spark batch) |
| Mempool | Not Doing §9.6; quỹ dùng multisig/private orderflow; cần node riêng/API trả phí |
| Neo4j, ClickHouse, Redis, RabbitMQ, Go/Rust API | Thêm ~5 hệ thống stateful trên kind single-node (RAM: `infra-ram.md`); Delta + Postgres + broadcast đủ ở scale này |
| DEX dumping, vesting unlock | Bài toán nghiệp vụ mới + token ngoài whitelist (AD5) |
| Redis tra nhãn theo từng event | Anti-pattern (≈0.2–1ms/lần qua mạng); broadcast in-memory là cách chuẩn (Flink broadcast state ≡ Spark broadcast join) |
