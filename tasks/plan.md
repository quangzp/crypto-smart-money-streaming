# Implementation Plan — Smart Money Data Platform

> Đội hình 4 người (A, B, C, D) · 10 tuần · Python · K8s bắt buộc (áp dụng cho Bài 2) · Spark bắt buộc.
> Task list chạy hàng ngày: `tasks/todo.md`. Thiết kế: `docs/design/architecture.md` + `docs/design/boundary-contract.md`.

## Overview

Xây nền tảng dữ liệu streaming end-to-end trên domain Smart Money Tracking đáp ứng 11 yêu cầu rubric của môn học. Project tách 2 bài con: **Bài 1 Data Simulator** (scrape lịch sử + replay giả lập nguồn live, owner A) và **Bài 2 Platform** (Kafka → Spark Structured Streaming → Delta Lakehouse → Spark batch → serving, trên K8s, owner B/C/D). Hai bài chỉ tiếp xúc nhau ở Kafka topic `transfers.v1` theo hợp đồng biên giới.

## Architecture Decisions

- **AD1 — Tách 2 bài con, biên giới Data API v1:** Bài 1 = mock data-source server (HTTP tự định nghĩa) + backfill; Bài 2 poll API như một nguồn ngoài thật (retry/circuit breaker đúng nghĩa production). Bài 2 cấm biết phía sau API là mock hay Etherscan thật. Cho phép A–D chạy song song; B/C/D phát triển ngay trên synthetic seed.
- **AD2 — Spark Structured Streaming (không engine tự viết):** đúng yêu cầu môn học; exactly-once = checkpoint + foreachBatch idempotent sink.
- **AD3 — Delta Lake trên MinIO:** time travel = versioning (rubric #1/#11), medallion architecture, partition + compression (rubric #4).
- **AD4 — K8s kind/k3d single-node + Helm:** bắt buộc theo môn học; áp dụng cho **Bài 2** (bao gồm poller ingestion); stateful qua Bitnami charts, app qua Deployment; HPA thật cho rubric #8. **Bài 1 chạy hoàn toàn ngoài cluster, không Docker** — backfill CLI + mock Data API server (uvicorn) trên host; poller trỏ `API_BASE_URL` về host qua `host.k3d.internal`/CoreDNS (chốt T2.1).
- **AD5 — Token whitelist v1:** ETH/USDT/USDC/WBTC — để `value_usd` có lịch sử giá sâu (CoinGecko/CryptoCompare free).
- **AD6 — Infra freeze sau tuần 2:** pin version mọi thứ tuần 1; sau đó chỉ viết artifact.
- **AD7 — Scaling model (chốt 30/09, sau review):** HPA/KEDA chỉ cho tầng stateless (poller; tín hiệu CPU + Kafka lag). Job streaming stateful **cấm HPA theo replica** (một query = một checkpoint) — scale bằng Spark native: `SparkApplication` (spark-operator, cluster mode) + dynamic allocation (`shuffleTracking.enabled`, min 1/max 3 executors) + graceful decommission (state store được migrate trước khi thu hồi executor). Trần parallelism = 12 partition `transfers.v1` + produce `key=address` (chốt trước lần chạy production đầu). `maxOffsetsPerTrigger` = backpressure; lag = tín hiệu scale chung.
- **AD8 — Gold modeling (chốt 13/10, trước T2.4):** chi tiết bảng/cột tại `docs/design/gold.md`. Ba quyết định: (1) netflow **tách 2 bảng** — `g_netflow` (entity × window, tổng USD) + `g_netflow_by_token` (entity × token × window), không dùng row rollup `token_symbol='ALL'`; (2) severity hybrid: `CRITICAL = (value_usd ≥ 5,000,000) ∨ (z_score ≥ 3)`, `HIGH` = còn lại qua rule ≥$1M, ngưỡng trong `config/gold.yaml`; (3) alert bị loại **không lưu bảng** — chỉ metric có label lý do (`alerts_suppressed_total{reason=...}`) + log; silver là audit trail, tái lập được.

## Task List

> Size: S ≤2 file · M 3–5 file · L >5 file (phải tách). Mỗi task có owner, acceptance criteria (AC), verification.

### Phase 1 — Nền tảng chung (Tuần 1)

- [x] **T1.1 (All, S): Repo bootstrap.** Python 3.12 monorepo 2 module — `simulator/` (Bài 1, owner A) và `platform/` (Bài 2, owner B/C/D), build 2 image riêng; dùng chung `contracts/` + `config/` + `tests/fixtures/`; `infra/` (k8s + helm); pytest, ruff, pre-commit, docker-compose.dev.yml theo profiles.
  - AC: `pytest` chạy sạch từ repo mới clone; CI (GitHub Actions) xanh trên PR.
- [x] **T1.2 (All, S): Boundary contract + Transfer schema v1.** Chốt `boundary-contract.md` thành code: v1 = pydantic `Transfer`; **v2.0 = Data API tự định nghĩa do Bài 1 phục vụ** — Transfer chuyển thành schema nội bộ Bài 2 (`platform/src/smplatform/contracts/`), golden fixtures theo theo hai phía (transfer_v1 nội bộ + data_api_v1 qua biên giới).
  - AC: parse đúng fixture v1; message sai schema bị từ chối kèm lý do; mock server trả đúng shape data_api_v1. *Đây là task chặn mọi task khác.* ✅ verified: fixtures 4 valid + 12 invalid, `test_transfer_v1_valid/invalid.py` + `test_data_api_contract.py` xanh (py3.12, 2026-10-10).
- [x] **T1.3 (A, M): Seed list từ eth-labels.** Pull dataset `dawsbot/eth-labels` (chainId=1), chọn ~100–300 ví (quỹ/MM + CEX hot/deposit), mapping sơ bộ `FUND_MM|CEX|OTHER`, xuất `config/seed_addresses.yaml` (address, entity_name, entity_type, source_label).
  - AC: ≥100 ví có nhãn; mỗi CEX lớn (Binance/Coinbase/OKX/Bybit) ≥5 ví; sample tay 20 nhãn map đúng. ✅ verified: 170 ví (FUND_MM 78 · CEX 88 · OTHER 4; Binance 13/Coinbase 18/OKX 10/Bybit 8), `test_seed_addresses.py` assert trọn AC.
- [x] **T1.4 (D, M): Cluster + stateful services.** kind/k3d cluster, Helm install Kafka (Bitnami), MinIO, Postgres; namespace + resource quota; kiểm chứng RAM.
  - AC: pod tất cả services Ready; tạo topic `transfers.v1` + `transfers.v1.dlq` thành công; ghi RAM thực tế vào doc. ✅ verified: `docs/design/infra-ram.md` ĐẠT 2026-09-28 (~1.6 GiB idle, smoke produce/consume OK).
- [x] **T1.5 (B, M): Synthetic Generator v0.** 4 kịch bản: ① dump trực tiếp $5M ② chuyển nội bộ cùng quỹ ③ dump qua ví trung gian ④ inflow+outflow hỗn hợp; deterministic (seed), seed vào SQLite của simulator (Bài 1, theo AD1/AD4) + xuất expected outputs JSON qua `simulator.seeding.cli` (code: `simulator/src/simulator/seeding/`).
  - AC: cùng seed → cùng output; ② phải được đánh dấu "phải bị loại" trong expected. ✅ verified: `test_seeding.py` + `test_determinism.py` (12 test) xanh 2026-10-09.
- [x] **T1.6 (C, M): Bronze trên Delta/MinIO.** Schema bronze + write/read util (partition `date`), nạp sample synthetic — delta-rs (`deltalake`), Delta protocol chuẩn để Spark T2.3/T2.4 đọc cùng bảng; CLI `smplatform.ingest.bronze_cli` (code: `platform/src/smplatform/ingest/bronze.py`).
  - AC: đọc lại byte-identical; time travel đọc được phiên cũ. ✅ verified: `test_bronze.py` (5 test: roundtrip identical · time travel v0 · partition prune · append-only · CLI) xanh trên Python 3.12, 2026-10-10.

### Phase 2 — Dữ liệu chảy end-to-end (Tuần 2–3) → CP1

- [x] **T2.1 (A+B, L): Backfill + Ingestion.** (Bài 1) Backfill CLI scrape Etherscan thật → SQLite canonical (pace ≤5 req/s, retry/tenacity, resume — khung đã có). (Bài 2) Poller Deployment đọc Data API v1 → quality gate → raw zone + bronze → Kafka `transfers.v1` (produce `key=address`, topic **12 partition** theo AD7); join giá daily CoinGecko → `value_usd`.
  - AC (sửa 2026-10-13, Risk #2 resolution): **≥50 seed ví có data transfer trong window**; không violate rate limit (log pacing); resume không trùng; poller trong cluster với tới mock trên host được. *(AC cũ "≥90% × 170 ví ≥8 tuần" bãi bỏ — 70% seed v1 inactive trong window, % trên list chết vô nghĩa.)*
  - ✅ verified (2026-10-10 + 2026-10-13): code + test xanh (92/92 → simulator suite 55/55 sau khi đổi seed v2); backfill Etherscan V2: 88,574 + top-up **30,891 = 119,473 transfers**, window block 25,706,193 → 26,182,249 (~66 ngày); resume không trùng; pace 3 req/s (key limit 3/s); poller in-cluster → mock host OK qua `host.docker.internal`; Kafka 12 partitions; bronze + DLQ hoạt động — chi tiết + root cause gap cũ + walker/census mới: `docs/design/ingestion.md` §7.
- [x] **T2.2 (A, M): Mock server + virtual clock.** Data API v1 (khung đã có: data plane `/v1/head` · `/v1/transfers`, control plane speed/seek/loop) + synthetic scenario seeding 4 kịch bản vào DB.
  - AC: 100x đạt ≥1.000 events/s qua HTTP; determinism (serve cùng window ở 1x và 100x → kết quả identical); thứ tự (block_number, log_index) tăng dần.
  - **Deadline cứng: cuối tuần 2.**
  - ✅ verified 2026-10-10: 55/55 test xanh (pytest py3.12). AC1: **49,942 events/s ≥ 1.000** (100x, full-range window 460k blocks, 170 addresses, 1,267 requests/12.6s qua HTTP thật — `simulator/scripts/loadtest_data_api.py`). AC2: `test_same_window_identical_at_1x_and_100x` + implicit-head variant (contract §4.3). AC3: test sort `(block_number, log_index)` đơn trang + đa trang (dedup đủ 18 key). Fix kiến trúc: 2 plane trước chạy 2 process = 2 clock độc lập (seek/speed qua :8001 không tác động :8000) → **`python -m simulator.server.run`**: 1 process 2 port dùng chung SimulatorState. Seed 4 kịch bản vào `simulator.db` (8 transfers, scenario ground truth: dump_direct · internal_transfer · dump_via_intermediary · mixed_flow).
- [x] **T2.3 (B, M): Stream skeleton.** Spark Structured Streaming consumer (checkpoint trên MinIO), parse Transfer v1, ghi silver; test với SyntheticSource.
  - AC: kill -9 giữa chừng → restart từ checkpoint, không mất event.
  - ✅ verified 2026-10-13: code `platform/src/smplatform/stream/` (schema/source/silver/job) + pin pyspark 3.5.x/delta-spark 3.2.1 chốt tại `docs/design/versions.md` §4; 49/49 test platform xanh gồm: parse 16 golden fixtures (invalid → quarantine kèm reason), sink MERGE idempotent replay ×3, **kill -9 (taskkill /F /T) giữa chừng → restart từ checkpoint → 4/4 event đúng 1 lần, record hỏng vào quarantine** (`tests/test_stream_recovery.py`, subprocess thật + SyntheticSource file-stream, marker `spark_slow`); checkpoint local FS, sẵn sàng `s3a://` MinIO (tự gắn fs.s3a.* từ env, `s3://`→`s3a://`); silver đọc 2 chiều Spark ↔ delta-rs; chi tiết: `docs/design/streaming.md`.
- [x] **T2.4 (C, M): Silver → Gold.** Transform + bảng gold cho alert & netflow; GE validation suite cơ bản vào CI.
  - AC: gold có dữ liệu sau khi replay synthetic; GE bắt được fixture lỗi.
  - ✅ verified 2026-10-13: code `platform/src/smplatform/gold/` (schema/transform/batch/validation) theo **AD8** — chi tiết `docs/design/gold.md`, ngưỡng `config/gold.yaml`; replay synthetic 4 kịch bản khớp ground truth `expected_outputs.json` (① alert CRITICAL · ② same-entity bị loại thành metric · ④ netflow +1.5M/−1.2M đúng JSON; ③ multi-hop là WS5); GE 1.24 ephemeral context suite bắt severity lạ / dưới ngưỡng / nội bộ / netflow sai phép trừ; 60/60 test platform xanh (`test_gold_transform.py` 5 · `test_gold_validation.py` 6).
- [x] **T2.5 (D, M): Observability skeleton + CI.** kube-prometheus-stack + Loki + Grafana; metrics cơ bản (ingest rate, consumer lag — bật **kafka-exporter/JMX**, hiện `metrics.jmx.enabled: false`); CI chạy pytest + GE.
  - AC: Grafana thấy metrics; CI red khi test fail.
  - ✅ verified 2026-10-13: poller expose `/metrics` (metrics.py — `sm_poller_*` + DLQ{reason}) + PodMonitor → scrape `up=1` · kube-prometheus-stack 92.3.0 + Loki 7.3.0 + kafka-exporter 4.0.0 (image danielqsj v1.9.0) ở ns `monitoring` riêng, values trim (chi tiết + pin: `docs/design/versions.md` §6, values: `infra/helm/values-*.yaml`, install idempotent trong `cluster-up.ps1` 8a–8c) · dashboard `sm-cp1` provisioned (grafana: port-forward svc/kps-grafana 3300:80) · CI pytest+GE có sẵn (lint pin ruff — T2.3a); AC "CI red khi test fail" đã đúng cơ chế từ T1.1

> **Checkpoint 1 (cuối tuần 3):** mock server (seed synthetic + data backfill) chảy end-to-end: Data API v1 → poller Bài 2 (trên K8s) → Kafka → stream → silver/gold → MinIO/Postgres. Grafana thấy dòng chảy. Review cả team.
>
> **✅ 2026-10-14 — ĐẠT:** pipeline end-to-end trên K8s: mock (host, replay loop) → poller (Deployment, produced ~1.6M msgs) → stream Job trong cluster (spark image, checkpoint MinIO) → silver 161,914 rows → gold job Completed → `g_alerts` bắt 2 alert thật ($5M CRITICAL — khớp Risk #2) · Grafana `sm-cp1` thấy dòng chảy (số thật: produced counter, DLQ breakdown, offsets 12 partitions) · deferred nhỏ (không chặn CP): drain nốt backlog replay + gold re-run đối chứng synthetic live (ground truth đã verified T2.4). Chi tiết: `tasks/todo.md` CP1.

### Phase 3 — Nghiệp vụ + tuning (Tuần 4–6) → CP2

- [ ] **T3.1 (B, M): Alert Job (Problem 1).** Label Registry từ seed list (eth-labels → FUND_MM/CEX/OTHER, normalize "Binance 14"→"Binance"); rule `FUND_MM→CEX ≥$1M`, loại nội bộ cùng entity; ghi alert vào gold + Postgres serving.
  - AC: synthetic ① bắt, ② loại, ③④ đúng; ngưỡng đọc từ config.
- [ ] **T3.2 (B, L): NetFlow Job (Problem 2).** Sliding event-time window 10p/1p per entity; managed state; determinism test (tốc độ replay khác nhau → output identical); recovery drill thành bài test tự động.
  - AC: synthetic ④ netflow đúng từng cửa sổ; drill kill-pod pass trong CI.
- [ ] **T3.3 (C, L): Spark Batch + benchmark.** Validation job (GE toàn diện trên gold), alpha analysis (join alert × giá, hit-rate vs baseline), sweep ngưỡng; **doc benchmark trước/sau tối ưu**: partitions, broadcast join, cache, AQE, executor memory, ANALYZE→CBO.
  - AC: bảng số trước/sau ≥2 chỉ số cải thiện có chú thích; hit-rate xuất CSV + markdown.
- [ ] **T3.4 (A, S): Late-arriving + DLQ tooling.** Chính sách late data (watermark/dedup cửa sổ), tool inspect + replay DLQ.
  - AC: message lỗi vào DLQ kèm lý do; tool replay DLQ chạy được.
- [ ] **T3.5 (D, M): Autoscaling + load test (theo AD7).** Deploy stream job qua spark-operator (`SparkApplication`, cluster mode); HPA/KEDA trên poller (tín hiệu CPU + Kafka lag); dynamic allocation min 1/max 3 executors + graceful decommission cho stream job; load test = replay `--loop --speed 100x`; tuning resource requests/limits.
  - AC: Grafana chụp được (a) poller replicas tăng và (b) executor Spark tăng khi load; consumer lag hồi phục sau load; không OOM; kill-executor giữa chừng không mất state (decommission migrate state store thành công).
- [ ] **T3.6 (D, M): Security & Governance.** RBAC, K8s Secrets (không secret nào trong git), MinIO bucket policy + SSE, TLS in-transit, audit log (bảng + Kafka audit topic).
  - AC: scan repo không có secret; audit log ghi được event "ai chạy job nào khi nào".

> **Checkpoint 2 (cuối tuần 6):** alert đúng trên synthetic ground truth; benchmark tuning có số; HPA scale thật dưới load; security baseline đạt.

### Phase 4 — Hardening + drill (Tuần 7–8) → CP3

- [ ] **T4.1 (D, M): Fault tolerance drills + DR.** Pod-kill drill (tầng app + tầng K8s), PVC backup/restore, node drain; DR runbook.
  - AC: kill giữa chừng → không mất không trùng (kiểm bằng đếm dedup key); restore drill có video/log.
- [ ] **T4.2 (B+C, M): Serving + Dashboard.** Hot/cold policy (Postgres 30 ngày / Parquet cold); Streamlit: alert feed, NetFlow chart, replay control.
  - AC: dashboard đọc dữ liệu thật replay; hot/cold chuyển dữ liệu >30 ngày.
- [ ] **T4.3 (All, S): RCA post-mortem.** Tiêm 1 failure có chủ đích (VD: broker down / price API 500), viết post-mortem timeline → root cause → action.
  - AC: bài post-mortem hoàn chỉnh trong `docs/`.
- [ ] **T4.4 (D, S): Alert rules vận hành.** Grafana alert rules (lag, job failure, ingest stall) → Telegram/email.
  - AC: test fire 1 rule, nhận notification.

> **Checkpoint 3 (cuối tuần 8):** drill kill-pod + restore + HPA chạy live trước cả nhóm.

### Phase 5 — Docs + tự chấm (Tuần 9)

- [ ] **T5.1 (All, M): Docs hoàn chỉnh + rubric self-assessment.** Kiến trúc cuối, ingestion design, streaming design (exactly-once trình bày đúng là *effectively-once*), storage design, scaling study, security/compliance doc (dữ liệu public, không PII, HA mức config), bảng tự chấm 11/11 kèm link artifact.
  - AC: mỗi rubric area có ≥1 link đến code/config/drill/dashboard.

### Phase 6 — Demo (Tuần 10)

- [ ] **T6.1 (All, S): Demo video + slide + buffer.** Kịch bản demo: replay 100x → alert nổ → HPA scale → Grafana → dashboard; thu video.
  - AC: video ≤10 phút, chạy trơn từ script demo.

## Risks and Mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| RAM máy dev không đủ cluster | High | Kiểm chứng T1.4; giảm Loki, Spark local mode; nâng cấp máy/nhượng 1 máy phụ |
| Seed list ít sự kiện ≥$1M | High | ~~Đếm ngay trên data T2.1~~ **RESOLVED 2026-10-13**: đo trên data v2 (119,473 transfers, ~66 ngày) = **4,555 sự kiện stablecoin ≥$1M** (USDC 2,913 + USDT 1,642) — dư cho alert demo; ETH/WBTC ≥$1M-proxy = 0 (dòng CEX window là stablecoin — đúng thực tế) |
| Infra yak-shaving nuốt tuần | High | AD6 freeze; pin version; chỉ cắt artifact, không thêm infra |
| Drift giữa dev và K8s | Med | Cùng image; config qua env; manifests trong repo từ tuần 1 |
| Etherscan rate limit/API đổi | Med | Pace 5 req/s + tenacity; bronze immutable nên chỉ scrape 1 lần |
| Exactly-once bị hỏi xoáy "thật không" | Med | Trình bày đúng thuật ngữ effectively-once + demo drill |
| Mock server (host) chết giữa load test/demo | Med | poller retry + circuit breaker tự hồi phục; tắt sleep + chạy cùng máy với cluster |

## Open Questions

1. "Multiple diverse sources" có tính synthetic là một nguồn? Nếu không → +1 API thương mại (+2 ngày, tuần 2).
2. Chấm bằng repo+video hay demo trực tiếp?
3. Tiêu chí "tín hiệu đủ giá trị" alpha analysis — quyết định tại CP2 khi có hit-rate.
