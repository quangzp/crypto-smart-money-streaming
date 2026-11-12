# Smart Money Data Platform — Kiến trúc

> Domain nghiệp vụ: xem `BUSINESS.md` (Whale-to-Exchange Detection + NetFlow Windowing).
> Hợp đồng giữa hai bài con: xem `boundary-contract.md`.
> Hướng chọn: xem `docs/ideas/smart-money-data-platform.md`.
> **Cập nhật 2026-10-14 (đã duyệt):** tách luồng Real-time / luồng Batching (AD9), label registry tách khỏi seed list (AD10), Data API v3 theo khoảng block — lý do + ngân sách độ trễ + kiến trúc tham chiếu production: §10. Sơ đồ §2–§4 đã vẽ lại theo bản này.
> **Cập nhật 2026-10-14 (2):** **hai luồng thu thập độc lập** (§10.5) — real-time đẩy qua `WS /v3/stream` → Kafka (không lưu raw); lịch sử kéo qua `/v3/transfers` đã chốt (trễ N block, mặc định 2) → raw zone + bronze **thẳng vào lakehouse**, không qua Kafka. Contract v3.1.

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
    subgraph BAI2["BÀI 2 — Platform (owner B · C · D) · local → K8s"]
        direction LR
        LIS["Listener real-time<br/>chỉ chuyển tiếp → Kafka"] --> K["Kafka transfers.v1 · 12 partitions"]
        K --> SP["Spark Structured Streaming<br/>Alert + NetFlow (luồng Real-time)"]
        SP --> SV["Postgres + alerts.v1<br/>→ Streamlit / Telegram"]
        BI["Batch ingest (landing)<br/>raw → bronze → silver"] --> LH["Delta Lakehouse<br/>bronze → silver → gold"]
        LH --> SB["Spark Batch<br/>đối soát · nhãn · baseline · alpha"]
        SB --> SV
        SB -.->|"nhãn + baseline"| SP
    end
    MS -.->|"WS /v3/stream (đẩy)"| LIS
    MS -.->|"GET /v3/transfers (kéo)"| BI
```

Biên giới duy nhất giữa hai bài là **Data API v3** do Bài 1 phục vụ, gồm **hai kênh cùng dữ liệu**: `WS /v3/stream` (đẩy block mới, mô phỏng websocket `eth_subscribe` của node) và `GET /v3/transfers` (kéo theo khoảng block, mô phỏng `eth_getLogs`) — chi tiết `boundary-contract.md` v3.1. Bài 2 không biết phía sau là mock hay nguồn thật — đường code ingestion giống hệt production.

## 3. Kiến trúc chi tiết Bài 2

Hai luồng **độc lập từ khâu thu thập** (AD9 + §10.5): **luồng Real-time** (`provisional`, mục tiêu p95 ≤ 20–30s) nhận dữ liệu **đẩy** qua `WS /v3/stream` → Kafka → Spark Streaming, **không lưu raw**, không đi qua lakehouse; **luồng Batching** (`final`) **kéo** dữ liệu đã chốt (`head − N`, N mặc định 2) qua `/v3/transfers` → raw zone + bronze **thẳng vào lakehouse (không qua Kafka)** → silver → gold, đối soát và nuôi stream bằng bảng tham chiếu (AD10). Hai luồng chỉ gặp nhau ở kho phục vụ (final ghi đè provisional) và bảng tham chiếu. Khối ⑥ (bài toán 3 — alpha) **làm sau khi bài 1 và 2 xong** (Phase 4, T4.6/T4.7).

```mermaid
flowchart LR
    subgraph SRC["① Nguồn — Simulator (FastAPI · SQLite từ Etherscan V2)"]
        WS["Kênh đẩy real-time<br/><i>WS /v3/stream<br/>production: eth_subscribe newHeads/logs</i>"]
        API["Kênh kéo lịch sử<br/><i>GET /v3/transfers<br/>production: eth_getLogs</i>"]
        PRICE["Giá thị trường<br/><i>Binance API</i>"]
    end

    subgraph INGF["②a Thu thập REAL-TIME — không lưu raw"]
        LIS["Listener real-time<br/>chỉ chuyển tiếp bản ghi gốc<br/>(kiểm tra + giá ở job stream)<br/><i>Python · websockets</i>"]
    end

    subgraph INGS["②b Thu thập BATCHING — có lưu raw"]
        BI["Batch ingest (landing)<br/>khoảng block tới head − N (N=2)<br/>ghi response gốc, không lọc<br/><i>Python · httpx</i>"]
        BL["Loader raw → bronze<br/>1 dòng / transfer, không lọc<br/><i>Python · delta-rs</i>"]
        PI["⑥ Thu chuỗi giá<br/>theo phút/giờ<br/><i>Python job định kỳ</i>"]
    end

    subgraph FAST["③a Luồng REAL-TIME — vài giây · provisional"]
        Q["Hàng đợi sự kiện<br/><i>Apache Kafka 4.0<br/>transfers.v1 · 12 partition</i>"]
        SS["Xử lý luồng<br/>Cảnh báo + NetFlow<br/><i>Spark Structured Streaming 3.5<br/>broadcast join</i>"]
        CFG["Cấu hình ngưỡng<br/><i>config/gold.yaml</i>"]
    end

    subgraph SLOW["③b Luồng BATCHING — định kỳ · final"]
        direction LR
        RAW[("RAW ZONE<br/>response gốc của API<br/><i>MinIO s3://lakehouse/lake/batch/raw</i>")]
        BR[("🥉 BRONZE v2<br/>mọi bản ghi, kể cả hỏng<br/>append-only · có thể trùng<br/><i>Delta Lake · MinIO</i>")]
        SLJ["Làm sạch<br/>kiểm tra + gắn giá + loại trùng<br/><i>Spark · đọc bronze tăng dần<br/>rules/quality.py · MERGE dedup_key</i>"]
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

    subgraph OUT["④ Kết quả"]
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

    %% Luồng REAL-TIME — đẩy, chưa chốt, không lưu raw
    WS -- "block mới (đẩy)" --> LIS
    PRICE -- "giá theo ngày<br/>(prices_daily)" --> SS
    LIS -- "bản ghi gốc" --> Q
    Q -- "giao dịch mới<br/>mỗi micro-batch" --> SS

    %% Luồng BATCHING — kéo, đã chốt, thẳng vào lakehouse (không qua Kafka)
    API -- "khoảng block đã chốt" --> BI
    BI -- "response gốc" --> RAW
    RAW -- "tách thành dòng" --> BL
    BL -- "mọi bản ghi" --> BR
    PRICE -- "giá theo ngày<br/>(prices_daily)" --> SLJ
    BR -- "đọc tăng dần" --> SLJ
    SLJ -- "hợp lệ + có giá" --> SL
    SLJ -- "hỏng / thiếu giá" --> QR
    SL --> SB

    SB -- "tính lại" --> GF
    SB -- "tính từ lịch sử" --> GR

    %% ⑥ Bài toán 3 — làm sau bài 1 + 2
    PRICE -. "chuỗi giá chi tiết" .-> PI
    PI -.-> GP
    GF -. "cảnh báo final" .-> GA
    GP -. "giá sau cảnh báo" .-> GA

    SS -- "provisional" --> SV
    SS -- "cảnh báo" --> AT
    AT --> DP
    DP --> TG
    SV --> UI

    GF -- "final / retracted<br/>(ghi đè)" --> SV
    GR -. "nạp lại 10–15 phút/lần<br/>(KHÔNG phải giao dịch)" .-> SS

    GA -. "hit-rate tổng hợp" .-> SV
    GA -. "xuất" .-> RP
    RP -.-> TEAM
    TEAM -. "chọn ngưỡng mới" .-> CFG
    CFG -. "đọc khi khởi động / nạp lại" .-> SS
```

Ghi chú (cập nhật 2026-10-14):
- **Hai luồng thu thập độc lập (§10.5):** listener real-time (đẩy, chưa chốt) chỉ phục vụ luồng Real-time; batch ingest (kéo, đã chốt — `to_block = head − N`, `N` cấu hình qua `BATCH_CONFIRMATIONS`, mặc định 2) là **nguồn duy nhất** của lakehouse. Kafka `transfers.v1` chỉ thuộc luồng Real-time. Hai nguồn độc lập ⇒ đối soát `provisional` (websocket) vs `final` (dữ liệu đã chốt) là phép đo thật.
- **Raw zone chỉ ở luồng Batching**, lưu response gốc của `/v3/transfers` lên MinIO `s3://lakehouse/lake/batch/raw/` (thay thư mục cục bộ/PVC của poller cũ). Luồng Real-time không lưu raw — dấu vết của những gì đã cảnh báo là bản `provisional` trong Postgres + Kafka retention.
- **Medallion thật (chốt 2026-10-16, T3.0g):** batch ingest chỉ *landing* vào raw zone. **Bronze suy ra từ raw** (loader `bronze_loader`, 1 dòng/transfer, giữ **mọi** bản ghi kể cả bản hỏng và contract creation, append-only, có thể trùng khi chạy lại một dải). **Silver suy ra từ bronze** (Spark đọc bronze tăng dần, áp `rules/quality.py` — kiểm tra + join bảng giá `prices_daily` → `value_usd` — rồi MERGE `dedup_key`; bản hỏng hoặc thiếu giá → quarantine kèm lý do). Dựng lại bronze = nạp lại từ raw; dựng lại silver = xóa checkpoint, chạy lại trên bronze; sửa giá = chạy lại job giá rồi dựng lại silver. Trước đây silver đọc thẳng Kafka (T2.3) và bronze chỉ giữ bản qua gate.
- **Stream không ghi gold.** Gold chỉ chứa kết quả `final` do batch tạo + bảng tham chiếu + phân tích; bản `provisional` chỉ nằm ở kho phục vụ → ranh giới nhanh / chính xác rõ ràng.
- **Stream chỉ đọc gold ở bảng tham chiếu** (nhãn + baseline): driver đọc lúc khởi động và làm mới định kỳ (10–15 phút hoặc khi version Delta đổi), broadcast xuống executor. **Không dùng stream-static join** (Delta đọc lại bảng tĩnh mỗi micro-batch).
- **Không còn quality gate ở khâu thu thập** (chốt 2026-10-16, thay quyết định 2026-10-14 "gate bỏ bản lỗi"): cả listener real-time lẫn batch ingest đều **chỉ chuyển tiếp/ghi nguyên bản ghi gốc**. Kiểm tra chất lượng nằm ở **một bộ luật Spark duy nhất** (`rules/quality.py`): job silver (Batching) và job stream (Real-time) cùng dùng; bản hỏng/thiếu giá vào bảng `quarantine` kèm lý do (đo được, dựng lại được) thay vì bị bỏ + log. Không mất bản ghi nào.
- **Batch không nằm trên luồng Real-time:** batch (ingest hoặc xử lý) chết → stream vẫn nhận dữ liệu từ websocket, dùng bản nhãn/baseline gần nhất; alert vẫn ra đúng SLO. Ngược lại websocket rớt → luồng Real-time hụt dữ liệu, luồng Batching vẫn đủ (bản `final` bắt lại các alert bị bỏ lỡ).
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
- App: **Deployment listener real-time** (1 replica — một kết nối websocket, giữ thứ tự) + **Deployment batch ingest worker** (stateless, nhiều replica) + **`SparkApplication` qua spark-operator (stream/batch jobs — cluster mode: driver + executor pods)**, ConfigMap/Secrets, liveness/readiness probes, resource requests/limits. Bài 1 chạy ngoài cluster không Docker: backfill CLI + mock Data API server (uvicorn); listener và batch ingest trong cluster trỏ về host qua **`host.docker.internal`** (chốt T2.1 — Docker Desktop resolve từ pod; chi tiết D1 trong `docs/design/ingestion.md`).
- **Scaling model (AD7 — hướng production; cập nhật 2026-10-14 (2)):** HPA/KEDA chỉ cho tầng **stateless** — ~~poller ingestion~~ ~~consumer ghi bronze~~ → **batch ingest worker**: các worker nhận **dải block** từ hàng đợi việc (bảng lease trong Postgres), xử lý song song; tín hiệu scale = **backlog = (head − N) − con trỏ đã chốt**. Listener real-time chạy 1 replica (scale không có nghĩa với một kết nối đẩy). Job streaming stateful **không scale theo replica** (một query = một checkpoint; hai process không cùng sở hữu một checkpoint) mà scale bằng cơ chế Spark native:
  - **Dynamic allocation**: `spark.dynamicAllocation.enabled=true`, `spark.dynamicAllocation.shuffleTracking.enabled=true` (K8s không có external shuffle service), `minExecutors=1`, `maxExecutors=3` (ceiling do single-node).
  - **Graceful decommission** để thu hồi executor đang giữ state store: `spark.kubernetes.executor.decommissionEnabled=true`, `spark.storage.decommission.enabled=true`, `spark.storage.decommission.streamingBlocks.enabled=true`.
  - Trần parallelism = **số partition `transfers.v1` = 12** — chốt trước lần chạy production đầu (không đổi sau khi có checkpoint dữ liệu thật). Key: ~~`address`~~ — ingest theo block fetch mỗi transfer đúng 1 lần nên key không còn phục vụ dedup; dùng **`from_address`** (giữ thứ tự theo ví gửi cho multi-hop WS5).
  - **Backpressure**: `maxOffsetsPerTrigger` giới hạn kích thước micro-batch; phần dư thể hiện là consumer lag — tín hiệu scale chung (dynamic allocation phản ứng qua scheduler backlog; KEDA scale batch ingest theo backlog block).
- Load test qua replay `loop` + `speed 100x` — loop có **replay epoch** (contract v3 §5.2) nên mỗi vòng là event mới, đường nghiệp vụ chịu tải thật; chứng minh scale bằng số đo trên Grafana/Spark UI: batch ingest replicas ↑ (backlog block giảm), executor count ↑, consumer lag hồi phục sau load, độ trễ alert vẫn trong SLO, không OOM.
- Observability (**tích hợp cuối cùng, sau K8s — T4.8**): **kube-prometheus-stack** (metrics: consumer lag, throughput, alert count, job duration, độ trễ theo chặng) + **Loki** (log aggregation) + Grafana dashboards + alert rules (→ Telegram/email, T4.4). Ứng dụng đã expose metrics từ trước (`/metrics` của listener + batch ingest — kế thừa `metrics.py` của poller; mốc thời gian theo chặng T3.7) nên T4.8 chỉ là gắn hạ tầng scrape/hiển thị, không sửa code.
- Security: RBAC, K8s Secrets, MinIO bucket policy + SSE, TLS in-transit, audit log (bảng + Kafka audit topic).
- Fault tolerance: Kafka replication factor, Delta time travel, PVC backup/restore drill, pod-kill drill (tầng app: kill giữa chừng → restart từ checkpoint, không mất không trùng).

## 4. Đường dữ liệu nghiệp vụ (tóm tắt từ BUSINESS.md)

Nghiệp vụ không đổi (BUSINESS.md); dưới đây là **đường dữ liệu** của từng bài toán sau AD9/AD10.

1. **Whale-to-Exchange Alert (event-level):** `EntityType(from)=FUND_MM ∧ EntityType(to)=CEX ∧ value_usd ≥ V_threshold ($1M)` → Critical Dump Alert; chuyển nội bộ cùng entity bị loại.
   - Đường: `WS /v3/stream` → listener → Kafka → stream (lọc stateless + enrich broadcast + dedup có watermark) → Postgres `provisional` + `alerts.v1` → dispatcher → người dùng. Batch đối soát trên dữ liệu **đã chốt** (batch ingest → bronze → silver) → `final`/`retracted`.
   - `EntityType = CEX` gồm cả **deposit address** do batch suy ra (đúng định nghĩa "Hot/Deposit Wallets" BUSINESS §2.1) — trên data thật 0 giao dịch quỹ nạp thẳng hot wallet, dòng tiền đi qua ví nạp.
2. **NetFlow Windowing (aggregated):** `NetFlow(E,W) = Inflow(E,W) − Outflow(E,W)` trên cửa sổ trượt 10 phút/bước 1 phút per entity; âm lớn = phân phối, dương lớn = tích lũy.
   - Đường: `WS /v3/stream` → listener → Kafka → stream (window event-time, output mode **update**) → Postgres `provisional` mỗi bước 1 phút; batch tính lại `final` trên dữ liệu đã chốt. Kênh đẩy giao block theo thứ tự ⇒ event đến đúng thứ tự, watermark nhỏ.
3. **Alpha analysis (Spark batch) — làm sau khi bài 1 và 2 xong (Phase 4):** nối alert `final` với chuỗi giá, đo hit-rate so với baseline ngẫu nhiên + sweep ngưỡng (tĩnh vs z-score) — chỉ đi luồng Batching.
   - Đường: job thu giá → bảng giá theo phút/giờ (gold) ┐ + gold alerts `final` → batch alpha → (a) hit-rate tổng hợp vào kho phục vụ → dashboard "độ tin cậy tín hiệu"; (b) báo cáo CSV + markdown → team duyệt → `config/gold.yaml` → stream nạp lại ngưỡng.
   - Vì sao làm sau: cần đủ alert thật để thống kê (phụ thuộc label registry v2), cần chuỗi giá chi tiết (giá daily ở poller chỉ đủ cho `value_usd`), và Open Question #4 (stablecoin → đo giá đồng nào).

## 5. Mapping 11 yêu cầu rubric → artifact

| # | Yêu cầu | Artifact |
|---|---|---|
| 1 | Data Ingestion | Bài 2: **2 luồng thu thập** — listener real-time (`WS /v3/stream` → Kafka) + batch ingest đã chốt (`/v3/transfers` → raw zone MinIO + bronze immutable = versioning); synthetic seed, kiểm tra chất lượng ở silver (`rules/quality.py` → quarantine theo lý do; dựng lại bronze/silver từ raw), late-arriving policy |
| 2 | Spark batch | `spark-jobs/`: validation + alpha; doc benchmark trước/sau: partition tuning, broadcast join, cache, AQE, executor memory, `ANALYZE`→CBO |
| 3 | Stream Processing | Structured Streaming: exactly-once (checkpoint + idempotent foreachBatch), event-time windowing, managed state, recovery drill |
| 4 | Data Storage | Delta medallion, partition `date`, snappy vs zstd benchmark, hot/cold policy |
| 5 | System Integration | K8s DNS service discovery, Services/load balancing, retry + circuit breaker quanh nguồn ngoài, structured errors (log + metric lý do loại) |
| 6 | Performance | Spark UI profiling, Redis cache query nóng dashboard, resource requests/limits, bài đo bottleneck theo tầng — **ngân sách độ trễ luồng Real-time đo theo chặng** (§10.3, T3.7) |
| 7 | Monitoring & Debugging | Prometheus metrics (kèm **kafka-exporter/JMX cho consumer lag**), Grafana dashboards, Loki logs, alert rules, 1 bài post-mortem RCA từ failure tiêm có chủ đích |
| 8 | Scaling | Load test 10x/100x (loop replay epoch) → **HPA/KEDA trên batch ingest worker (stateless, theo backlog block) + dynamic allocation executors Spark** (AD7, đo trên Grafana); doc resource planning + ước lượng cost cloud |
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
| Platform | Tuần 4–6: docker compose local · Phase 4: Kubernetes kind/k3d · Helm · HPA/KEDA (batch ingest worker) · spark-operator (Spark jobs) |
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
- Đặt tên module theo năng lực / đường dữ liệu (`realtime/`, `batch/`, `rules/`), không theo domain (`whale-detection/`). Domain chỉ nằm ở rule config và gold table.

### 9.2. Workstream kỹ thuật: 3 nghiệp vụ + 4 cơ chế chất lượng

| # | Workstream | Tầng | Năng lực hệ thống mua | Rubric | Owner | Ưu tiên |
|---|---|---|---|---|---|---|
| 1 | Whale-to-Exchange Alert (gốc) | Stream | Low-latency exactly-once detection — baseline đo mọi thứ khác | #3, #6 | C | P0 |
| 2 | NetFlow Windowing (gốc) | Stream | Stateful event-time windowing + watermark, managed state | #3 | C | P0 |
| 3 | Signal Lifecycle `provisional→final` ⭐ | Stream+Batch+Serving | Reconciliation 2 pipeline độc lập, MERGE idempotent, late-data policy, **bằng chứng correctness** | #1, #9, #11 | B+D | **P0 — điểm lambda** |
| 4 | Adaptive threshold (z-score baseline) ⭐ | Batch→Stream | Batch nuôi stream: gold baseline broadcast join; benchmark broadcast vs shuffle | #2, #6, #9 | C+D | **P0 — điểm lambda** |
| 5 | Multi-hop dump detection + confidence ⭐ | Stream | Sessionization stateful (`flatMapGroupsWithState`) | #3, #9 | C | P1 |
| 6 | Holdings snapshot + exposure % ⭐ | Batch+Serving | Full reprocessing master dataset, Delta time travel, benchmark partition/zstd | #2, #4, #11 | D | P1 |
| 7 | Token NetFlow index + percentile + leaderboard ⭐ | Batch+Serving | Gold aggregation, hot/cold split, Redis cache có việc thật | #4, #6 | D | P2 |

⭐ = bổ sung so với thiết kế gốc. Bài 3 + 4 + 6 là bộ ba khiến kiến trúc **phải là lambda** (batch view chính xác-trễ + speed view nhanh-có-thể-sai + serving merge — đúng định nghĩa Marz & Warren).

**Thứ tự cắt nếu kẹt tiến độ:** 7 → 5 → 6. Tuyệt đối giữ 3 và 4.

**Cập nhật 2026-10-14 (AD9/AD10):**
- WS1 + WS2 chạy trên **luồng Real-time** (đọc thẳng Kafka → Postgres/`alerts.v1`), không đọc silver.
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
| Elastic response | executor 1→3, batch ingest replica ↑ (backlog block giảm), lag hồi phục < 5 min sau burst | Grafana |

Chi tiết đo lường sẽ tách thành `docs/design/slo.md` khi triển khai (T3.7). Trước khi có observability (T4.8), số đo SLO lấy từ **mốc thời gian theo chặng** ghi vào log/bảng Postgres và script tính p50/p95; T4.8 chuyển cùng số đó sang Prometheus histogram + Grafana. Lưu ý: ở 100x, 1 giây thực ≈ 20 phút event-time — SLO độ trễ **luôn đo bằng thời gian thực** từ lúc event xuất hiện ở API, không đo bằng `block_time`. Mốc thời gian theo chặng nằm ở Kafka header + metrics, **không** lưu vào gold (giữ determinism AD8).

### 9.4. Load Profiles — "Market Event Day" (1 kịch bản replay duy nhất)

Nghiệp vụ thiết kế hình dạng tải để test hệ thống, map thẳng vào 4 kịch bản seed có sẵn:

| Giai đoạn | Kịch bản seed | Test năng lực hệ thống |
|---|---|---|
| Steady state | Chuyển nền đều | Baseline latency SLO |
| Flash dump burst (10x / 2 phút) | Nhiều quỹ xả cùng lúc | HPA/KEDA batch ingest, dynamic allocation, backpressure `maxOffsetsPerTrigger` |
| Late-data wave (trễ 15–40 phút) | Sự kiện trễ do pace Etherscan | Watermark, event-time windowing, reconciliation |
| Poison records | Schema lỗi, trùng `tx_hash` | Quarantine ở silver (lý do + tỉ lệ theo dải), dedup; dựng lại bronze/silver từ raw |
| Chaos drill | Kill executor/broker giữa burst | Exactly-once checkpoint, RTO < 2 min |
| Nightly batch | Đối soát cuối ngày | Final rebuild, reliability % |

Sẽ tách thành `docs/design/load-profiles.md` khi triển khai (T3).

### 9.5. Ma trận bằng chứng định lượng theo rubric

| # | Bằng chứng cần có |
|---|---|
| 1 | Dup rate sau silver ≈ 0%; late-data % xử lý đúng event-time; số bản ghi quarantine theo lý do + dựng lại bronze/silver từ raw |
| 2 | Bảng benchmark AQE on/off, broadcast vs shuffle, zstd vs snappy |
| 3 | Pod-kill drill: input count == output count; checkpoint restore time |
| 4 | Kích thước/query time bronze→gold; hot/cold hit rate |
| 5 | Circuit breaker mở khi mock API chết → batch ingest sống; listener tự resume websocket (`from_block`); retry p95 |
| 6 | Latency breakdown theo tầng; Redis hit % (before/after) |
| 7 | RCA post-mortem có timeline từ Grafana/Loki |
| 8 | Đồ thị burst: replicas/executors ↑, lag hồi phục < 5 min |
| 9 | GE suite trong CI; determinism test; reliability % speed-vs-batch |
| 10 | Audit log truy vết được; secret không nằm trong image |
| 11 | RTO/RPO đo được mỗi drill; demo time-travel rebuild |

### 9.6. Mở rộng mục Not Doing (theo nghiên cứu 2026-10-05)

Bổ sung vào danh sách mục 8: stablecoin mint/burn monitoring (cần nguồn ngoài `transfers.v1`, phá biên giới Data API v1) · mempool surveillance kiểu Blocknative (cần node/websocket nguồn) · TimescaleDB (Postgres partition + Delta gold đủ ở scale này) · ML scoring / feature store (z-score baseline đã chiếm 80% giá trị "ML nhẹ" mà không cần model serving infra).

---

## 10. Phụ lục cập nhật 2026-10-14 — Tách luồng Real-time / luồng Batching (AD9, AD10, contract v3)

> **Trạng thái:** đã duyệt (cả 4 owner, 2026-10-14). Task: `tasks/plan.md` T3.0, T3.0b, T3.1–T3.3d, T3.7, T4.5.
> **Không đổi:** 3 bài toán nghiệp vụ (BUSINESS.md), stack (AD6 infra freeze — không thêm hệ thống mới, chỉ thêm topic `alerts.v1` + dispatcher dạng app).

### 10.1. Vấn đề của thiết kế trước (review sau CP1)

| # | Vấn đề | Bằng chứng |
|---|---|---|
| 1 | Alert ra từ **batch sau silver/gold**, rồi qua job hot/cold mới tới Postgres → không đạt alert < 60s; ngay cả kế hoạch T3.1 cũ vẫn đi Stream → Delta → Hot/Cold → Postgres | Sơ đồ §3 cũ; T2.4 là batch chạy tay |
| 2 | Poller **kéo theo từng ví**: thời gian 1 lượt = số ví × số endpoint ÷ rate limit; mock không có rate limit nên che nút thắt | 50 ví × 2 endpoint ÷ 3 req/s ≥ 33s/lượt với Etherscan thật |
| 3 | Raw zone + bronze ghi **trên luồng Real-time** (trước khi coi trang là xong) | `ingest/poller.py` |
| 4 | Label registry = 50 ví seed → quỹ nạp sàn qua deposit address không bao giờ khớp rule | Data thật: stablecoin ≥$1M FUND_MM → CEX trực tiếp = **0**; FUND_MM → ví không nhãn = 3,656; 335 giao dịch (~$948M) chuyển tiếp vào ví CEX trong 24h |
| 5 | Poller quét lần lượt từng ví → event-time lệch tới cả 1 lượt quét (ở 100x: hàng chục phút) → watermark phải rất lớn | 100 block/s × 12s = 20 phút event-time mỗi giây thực |
| 6 | Cursor v1 theo block kẹt khi 1 block > `limit` (poller bỏ phần còn lại của block); sort `(block_number, log_index)` không duy nhất | Block lớn nhất 1,461 bản ghi; 74,182 nhóm trùng `(block_number, log_index)` |
| 7 | Loop replay phát lại event cũ → silver dedup hết, stream coi là trễ → load test không sinh tải nghiệp vụ | CP1: ~1.6M produced → 161,914 silver rows |

### 10.2. Quyết định

- **AD9 — Tách luồng Real-time / luồng Batching:** alert + netflow `provisional` đi Kafka → stream → Postgres/`alerts.v1` → dispatcher; lakehouse + batch chạy song song, không bao giờ nằm trên đường cảnh báo. ~~Poller chỉ ghi Kafka; bronze do consumer riêng (đối tượng HPA).~~ → **cập nhật §10.5:** hai luồng thu thập độc lập — listener websocket → Kafka; batch ingest đã chốt → raw + bronze (đối tượng HPA).
- **AD10 — Label registry tách khỏi seed list; batch nuôi stream:** registry = eth-labels đầy đủ + deposit address suy ra bởi batch, Delta SCD2; baseline z-score (WS4). Stream nạp lại định kỳ, broadcast join.
- **Contract v3:** `/v3/transfers` theo khoảng block, cursor khóa tổng `(block_number, log_index, tx_hash)`, loop có replay epoch, `block_time` đơn điệu (`boundary-contract.md`).
- **Vòng đời tín hiệu:** `provisional → final | retracted`, cấm hạ cấp.

### 10.3. Ngân sách độ trễ luồng Real-time (thiết kế — đo thật ở T3.7)

| Chặng | Trước (ước lượng) | Sau (mục tiêu) |
|---|---|---|
| Nguồn → thu thập | 5–30s (mock), ≥33s (Etherscan thật) — tăng theo số ví | **< 1s** — kênh đẩy `WS /v3/stream` (§10.5); trước đó (poll theo block) ≤ 5s |
| Thu thập → Kafka | + ghi raw/bronze mỗi trang | < 1s (listener chỉ produce; raw/bronze thuộc batch ingest) |
| Kafka → quyết định alert | micro-batch → MERGE silver (tăng theo kích thước bảng) → batch gold (chạy tay) | ≤ 5s (trigger 1–2s, lọc stateless) |
| → Serving | job hot/cold theo lịch (phút) | ≤ 2s (ghi thẳng Postgres + `alerts.v1`) |
| → Người dùng | Streamlit tự tải lại 5–30s | ≤ 5s (dispatcher push) |
| **Tổng p95** | **không giới hạn** (alert từ batch) / 1–3 phút (T3.1 cũ) | **≈ 15–20s** (SLO cam kết < 30s) |

### 10.4. Kiến trúc tham chiếu production và lý do không chọn

Một kiến trúc "production thật" kiểu Arkham/Nansen thường gồm: RPC node riêng + websocket `newHeads`/`logs` + mempool, Kafka/Redpanda, **Flink CEP**, Redis cho tra cứu nhãn, Neo4j gom cụm ví, ClickHouse, Redis Pub/Sub/RabbitMQ, API Go/Rust. Dự án **mượn ý tưởng, giữ stack**:

| Ý tưởng mượn | Hiện thực trong stack hiện tại |
|---|---|
| Ingest theo block/log | Data API v3 theo khoảng block (≈ `eth_getLogs`) cho luồng Batching |
| Websocket `newHeads`/`logs` cho real-time | `WS /v3/stream` (contract v3.1) cho luồng Real-time — §10.5 |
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

### 10.5. Hai luồng thu thập độc lập (chốt 2026-10-14 (2) — contract v3.1)

**Lý do:** poller REST chỉ là bản mô phỏng; ở production luồng real-time là **websocket của node**
(`eth_subscribe`), còn dữ liệu đầy đủ/đã chốt lấy bằng **kéo lịch sử** (`eth_getLogs`/archive API).
Hai kiểu nguồn có tính chất khác nhau nên được tách thành hai luồng thu thập riêng:

| | Luồng Real-time | Luồng Batching (lịch sử đã chốt) |
|---|---|---|
| Kênh | `WS /v3/stream` (đẩy) | `GET /v3/transfers` (kéo) |
| Dữ liệu | Block mới nhất, **chưa chốt** (production: có thể reorg, có thể rớt khi mất kết nối) | Khoảng block tới `head − N` — **đã chốt**; `N` = `BATCH_CONFIRMATIONS`, mặc định **2**, cấu hình được |
| Thành phần Bài 2 | Listener (1 replica) → Kafka `transfers.v1` (chỉ chuyển tiếp) | Batch ingest worker (song song theo dải block) → raw zone; loader raw → bronze (1 writer) |
| Lưu raw | **Không** (ưu tiên độ trễ; dấu vết = `provisional` trong Postgres + Kafka retention) | **Có** — response gốc lên MinIO `s3://lakehouse/lake/batch/raw/` |
| Kafka | Có | **Không** — ghi thẳng vào lakehouse |
| Bản ghi lỗi | Bỏ + log + metric `rejected_total{reason}` | Bỏ + log + metric (bản gốc còn nguyên trong raw zone) |
| Kết quả | `provisional` | `final` / `retracted` |

**Hệ quả:**
- Đối soát `provisional` vs `final` so **hai nguồn độc lập** (dữ liệu chưa chốt vs đã chốt) — reliability % là phép đo thật, đúng tiền lệ Twitter (nghiệm thu stream bằng tỉ lệ khớp với batch).
- Websocket rớt → luồng Real-time hụt; luồng Batching vẫn đủ và bắt lại alert bị bỏ lỡ ở bản `final`.
- Không gọi REST gấp đôi cho cùng mục đích: kênh đẩy không tốn quota REST; chỉ batch ingest gọi `/v3/transfers`.
- Lỗ hổng cũ được đóng: raw zone (trước đây chỉ poller thấy response gốc) và contract creation (trước đây không vào được bronze từ Kafka) đều thuộc batch ingest.
- Thay thế: poller REST (T2.1) và "consumer Kafka ghi bronze" (đề xuất trước của AD9) — xem `plan.md` T3.0b.
